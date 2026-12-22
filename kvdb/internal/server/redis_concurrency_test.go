//go:build redis_diff && unix

package server

import (
	"fmt"
	"sync"
	"testing"

	p "kvdb/internal/protocol"
)

func TestRedisCompatibilityConcurrentSetNX(t *testing.T) {
	f := startDifferential(t)
	for _, name := range []string{"Redis", "KVDB"} {
		t.Run(name, func(t *testing.T) {
			dial := adapterDialer(f, t, name)
			const clients = 8
			peers := make([]diffAdapter, clients)
			for i := range peers {
				peers[i] = dial()
			}
			actions := make(chan string, clients)
			errs := runSimultaneous(clients, func(i int) error {
				value := fmt.Sprintf("%s-%d", name, i)
				got, err := peers[i].do(diffCommand{op: p.OpSetNX, key: "race", value: value})
				if err != nil {
					return err
				}
				switch got.result.kind {
				case "applied":
					actions <- value
				case "unchanged":
				default:
					return fmt.Errorf("SETNX %q returned %s → %s", value, got.raw, got.result)
				}
				return nil
			})
			for err := range errs {
				t.Error(err)
			}
			close(actions)
			if len(actions) != 1 {
				t.Fatalf("%s wanted one SETNX winner, got %d", name, len(actions))
			}
			winner := <-actions
			got, err := dial().do(diffCommand{op: p.OpGet, key: "race"})
			if err != nil || !sameResult(got.result, val(winner)) {
				t.Fatalf("%s winner %q, final result %+v, %v", name, winner, got, err)
			}
		})
	}
}

func TestRedisCompatibilityConcurrentExec(t *testing.T) {
	f := startDifferential(t)
	for _, name := range []string{"Redis", "KVDB"} {
		t.Run(name, func(t *testing.T) {
			dial := adapterDialer(f, t, name)
			first, second, observer := dial(), dial(), dial()
			keys := [2]string{"a", "b"}
			for _, key := range keys {
				if err := requireResult(observer, diffCommand{op: p.OpSet, key: key, value: "initial"}, result("ok")); err != nil {
					t.Fatal(err)
				}
			}
			for _, peer := range []diffAdapter{first, second} {
				if err := requireResult(peer, diffCommand{op: p.OpMulti}, result("ok")); err != nil {
					t.Fatal(err)
				}
			}
			if err := requireResult(first, diffCommand{op: p.OpSet, key: keys[0], value: "before-exec"}, result("queued")); err != nil {
				t.Fatal(err)
			}
			if err := requireResult(first, diffCommand{op: p.OpSet, key: keys[1], value: "before-exec"}, result("queued")); err != nil {
				t.Fatal(err)
			}
			if err := requireResult(observer, diffCommand{op: p.OpGet, key: keys[0]}, val("initial")); err != nil {
				t.Fatal(err)
			}
			if err := requireResult(first, diffCommand{op: p.OpExec}, results(result("ok"), result("ok"))); err != nil {
				t.Fatal(err)
			}
			if err := requireResult(observer, diffCommand{op: p.OpGet, key: keys[1]}, val("before-exec")); err != nil {
				t.Fatal(err)
			}
			if err := requireResult(second, diffCommand{op: p.OpDiscard}, result("ok")); err != nil {
				t.Fatal(err)
			}
			peers := []diffAdapter{first, second, observer}
			const rounds = 32
			permitted := map[string]bool{"before-exec": true}
			for i := range 2 {
				for round := range rounds {
					permitted[fmt.Sprintf("writer-%d/%d", i, round)] = true
				}
			}
			errs := runSimultaneous(len(peers), func(i int) error {
				peer := peers[i]
				order := keys
				if i == 1 {
					order = [2]string{keys[1], keys[0]}
				}
				for round := range rounds {
					if err := requireResult(peer, diffCommand{op: p.OpMulti}, result("ok")); err != nil {
						return err
					}
					for _, key := range order {
						cmd := diffCommand{op: p.OpGet, key: key}
						if i < 2 {
							cmd.op = p.OpSet
							cmd.value = fmt.Sprintf("writer-%d/%d", i, round)
						}
						if err := requireResult(peer, cmd, result("queued")); err != nil {
							return err
						}
					}
					if i < 2 {
						if err := requireResult(peer, diffCommand{op: p.OpExec}, results(result("ok"), result("ok"))); err != nil {
							return err
						}
					} else if err := checkAtomicSnapshot(observer, permitted); err != nil {
						return err
					}
				}
				return nil
			})
			for err := range errs {
				t.Error(err)
			}
			// The final state is a complete last transaction from one of the writers.
			latest := map[string]bool{fmt.Sprintf("writer-0/%d", rounds-1): true, fmt.Sprintf("writer-1/%d", rounds-1): true}
			for _, key := range keys {
				got, err := observer.do(diffCommand{op: p.OpGet, key: key})
				if err != nil || got.result.kind != "bytes" || !latest[got.result.text] {
					t.Fatalf("final %q: %+v, %v", key, got, err)
				}
				latest = map[string]bool{got.result.text: true}
			}
		})
	}
}

func adapterDialer(f diffFixture, t *testing.T, name string) func() diffAdapter {
	if name == "Redis" {
		return func() diffAdapter { return f.redis(t) }
	}
	return func() diffAdapter { return f.kvdb(t) }
}

func runSimultaneous(n int, work func(int) error) <-chan error {
	var wg sync.WaitGroup
	ready, start := make(chan struct{}, n), make(chan struct{})
	errs := make(chan error, n)
	for i := range n {
		wg.Go(func() {
			ready <- struct{}{}
			<-start
			if err := work(i); err != nil {
				errs <- err
			}
		})
	}
	for range n {
		<-ready
	}
	close(start)
	wg.Wait()
	close(errs)
	return errs
}

func requireResult(a diffAdapter, cmd diffCommand, want diffResult) error {
	o, err := a.do(cmd)
	if err != nil || !sameResult(o.result, want) {
		return fmt.Errorf("%s: %s → %s (%v); expected %s", cmd, o.raw, o.result, err, want)
	}
	return nil
}

// The observer's two GETs are executed in its own transaction so they form a snapshot.
func checkAtomicSnapshot(a diffAdapter, allowed map[string]bool) error {
	got, err := a.do(diffCommand{op: p.OpExec})
	if err != nil {
		return fmt.Errorf("snapshot EXEC: %w", err)
	}
	items := got.result.children
	if got.result.kind != "array" || len(items) != 2 || items[0].kind != "bytes" ||
		!sameResult(items[0], items[1]) || !allowed[items[0].text] {
		return fmt.Errorf("partial or corrupt transaction snapshot: %s → %s", got.raw, got.result)
	}
	return nil
}
