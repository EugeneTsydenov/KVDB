package server

import (
	"bytes"
	"errors"
	"fmt"
	"hash/fnv"
	"sync"
	"testing"

	"kvdb/internal/client"
	"kvdb/internal/protocol"
	"kvdb/internal/protocol/pb"
	"kvdb/internal/storage"
)

func TestTCPTransactionSessions(t *testing.T) {
	store := storage.NewMemoryStore(64)
	addr := startStoreTCP(t, store)
	a, b := dialKV(t, addr), dialKV(t, addr)
	empty := protocol.Request{}
	key := protocol.Request{Key: []byte("tx")}
	set := protocol.Request{Key: key.Key, Value: []byte("commit")}
	doKV(t, a, protocol.OpExec, empty, protocol.StatusInvalidArgument)
	doKV(t, a, protocol.OpDiscard, empty, protocol.StatusInvalidArgument)
	doKV(t, a, protocol.OpMulti, empty, protocol.StatusOK)
	if results := doKV(t, a, protocol.OpExec, empty, protocol.StatusOK).BatchResults; len(results) != 0 {
		t.Fatalf("empty EXEC = %+v", results)
	}
	doKV(t, a, protocol.OpMulti, empty, protocol.StatusOK)
	doKV(t, b, protocol.OpMulti, empty, protocol.StatusOK)
	doKV(t, a, protocol.OpSet, set, protocol.StatusQueued)
	doKV(t, a, protocol.OpGet, key, protocol.StatusQueued)
	doKV(t, a, protocol.OpGet, protocol.Request{Key: []byte("missing")}, protocol.StatusQueued)
	doKV(t, a, protocol.OpSetNX, set, protocol.StatusQueued)
	doKV(t, b, protocol.OpGet, key, protocol.StatusQueued)
	before := doKV(t, b, protocol.OpExec, empty, protocol.StatusOK).BatchResults
	if len(before) != 1 || before[0].Op != protocol.OpGet || before[0].Status != protocol.StatusNotFound {
		t.Fatalf("uncommitted value visible: %+v", before)
	}
	results := doKV(t, a, protocol.OpExec, empty, protocol.StatusOK).BatchResults
	ops := []protocol.OpCode{protocol.OpSet, protocol.OpGet, protocol.OpGet, protocol.OpSetNX}
	statuses := []protocol.Status{protocol.StatusOK, protocol.StatusOK, protocol.StatusNotFound, protocol.StatusNotSet}
	if len(results) != len(ops) {
		t.Fatalf("EXEC results = %+v", results)
	}
	for i, r := range results {
		if r.Op != ops[i] || r.Status != statuses[i] {
			t.Fatalf("result %d: %+v", i, r)
		}
	}
	if !bytes.Equal(results[1].Value, set.Value) {
		t.Fatalf("EXEC read-your-writes = %q", results[1].Value)
	}
	if got := doKV(t, b, protocol.OpGet, key, protocol.StatusOK).Value; !bytes.Equal(got, set.Value) {
		t.Fatalf("committed value = %q", got)
	}
	doKV(t, a, protocol.OpExec, empty, protocol.StatusInvalidArgument)

	for _, tc := range []struct {
		name string
		op   protocol.OpCode
		req  protocol.Request
	}{
		{"nested MULTI", protocol.OpMulti, empty}, {"missing GET key", protocol.OpGet, empty}, {"forbidden PING", protocol.OpPing, empty},
	} {
		t.Run(tc.name, func(t *testing.T) {
			doKV(t, a, protocol.OpMulti, empty, protocol.StatusOK)
			doKV(t, a, protocol.OpDel, key, protocol.StatusQueued)
			doKV(t, a, tc.op, tc.req, protocol.StatusInvalidArgument)
			doKV(t, a, protocol.OpGet, key, protocol.StatusQueued)
			doKV(t, a, protocol.OpExec, empty, protocol.StatusExecAbort)
			doKV(t, a, protocol.OpExec, empty, protocol.StatusInvalidArgument)
			if v, err := store.Get(string(key.Key)); err != nil || !bytes.Equal(v.Data, set.Value) {
				t.Fatalf("aborted transaction changed storage: %+v, %v", v, err)
			}
		})
	}
	doKV(t, a, protocol.OpMulti, empty, protocol.StatusOK)
	doKV(t, a, protocol.OpDel, key, protocol.StatusQueued)
	doKV(t, a, protocol.OpDiscard, empty, protocol.StatusOK)
	doKV(t, a, protocol.OpDiscard, empty, protocol.StatusInvalidArgument)
	// A raw half-close lets the test observe completed server-side teardown before reading storage.
	conn := dialWire(t, addr)
	multi, setOp := protocol.OpMulti.ToPbOperation(), protocol.OpSet.ToPbOperation()
	sendRequest(t, conn, 1, multi, &pb.Request{})
	expectWire(t, conn, 1, multi, protocol.StatusOK)
	sendRequest(t, conn, 2, setOp, &pb.Request{Key: []byte("abandoned"), Value: []byte("x")})
	expectWire(t, conn, 2, setOp, protocol.StatusQueued)
	if err := conn.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	expectTCPClosed(t, conn)
	doKV(t, b, protocol.OpGet, protocol.Request{Key: []byte("abandoned")}, protocol.StatusNotFound)
	doKV(t, a, protocol.OpGet, key, protocol.StatusOK)
}

func TestTCPTransactionQueueBoundary(t *testing.T) {
	store := storage.NewMemoryStore(64)
	c := dialKV(t, startStoreTCP(t, store))
	empty := protocol.Request{}
	set := protocol.Request{Key: []byte("limit"), Value: []byte("x")}
	for _, overflow := range []bool{false, true} {
		doKV(t, c, protocol.OpMulti, empty, protocol.StatusOK)
		for range 1024 {
			doKV(t, c, protocol.OpSet, set, protocol.StatusQueued)
		}
		if overflow {
			doKV(t, c, protocol.OpSet, set, protocol.StatusTooLarge)
			doKV(t, c, protocol.OpExec, empty, protocol.StatusExecAbort)
			if _, err := store.Get("limit"); !errors.Is(err, storage.ErrEntryNotFound) {
				t.Fatalf("overflow committed queued SET: %v", err)
			}
		} else {
			r := doKV(t, c, protocol.OpExec, empty, protocol.StatusOK)
			if len(r.BatchResults) != 1024 {
				t.Fatalf("result count %d", len(r.BatchResults))
			}
			for i, result := range r.BatchResults {
				if result.Op != protocol.OpSet || result.Status != protocol.StatusOK {
					t.Fatalf("result %d = %+v", i, result)
				}
			}
			doKV(t, c, protocol.OpDel, protocol.Request{Key: set.Key}, protocol.StatusOK)
		}
	}
}

func TestTCPConcurrentSetNXAndOrdinaryCommands(t *testing.T) {
	store := storage.NewMemoryStore(64)
	addr := startStoreTCP(t, store)
	key := []byte("shared")
	const clients = 8
	peers := make([]*client.Client, clients)
	for i := range peers {
		peers[i] = dialKV(t, addr)
	}
	type result struct {
		value    []byte
		response protocol.Response
		err      error
	}
	winners := make(chan result, clients)
	runConcurrent(t, clients, func(i int) {
		value := []byte(fmt.Sprintf("client-%d", i))
		r, err := peers[i].Do(protocol.Packet{Op: protocol.OpSetNX, Request: &protocol.Request{Key: key, Value: value}})
		winners <- result{value, r, err}
	})
	var winner []byte
	for range clients {
		r := <-winners
		if r.err != nil {
			t.Fatal(r.err)
		}
		switch r.response.Status {
		case protocol.StatusOK:
			if winner != nil {
				t.Fatal("multiple SETNX winners")
			}
			winner = r.value
		case protocol.StatusNotSet:
		default:
			t.Fatalf("unexpected SETNX status %s", r.response.Status)
		}
	}
	got, err := store.Get(string(key))
	if winner == nil || err != nil || !bytes.Equal(winner, got.Data) {
		t.Fatalf("winner %q, storage %q, error %v", winner, got.Data, err)
	}
	doKV(t, peers[0], protocol.OpSet, protocol.Request{Key: key, Value: []byte("shared-value")}, protocol.StatusOK)
	runConcurrent(t, clients, func(i int) {
		for range 12 {
			r, err := peers[i].Do(protocol.Packet{Op: protocol.OpGet, Request: &protocol.Request{Key: key}})
			if err != nil || (r.Status != protocol.StatusNotFound && (r.Status != protocol.StatusOK || string(r.Value) != "shared-value")) {
				t.Errorf("concurrent GET = %+v, %v", r, err)
				return
			}
			op := protocol.OpSet
			req := protocol.Request{Key: key, Value: []byte("shared-value")}
			if i%2 == 0 {
				op = protocol.OpDel
				req.Value = nil
			}
			r, err = peers[i].Do(protocol.Packet{Op: op, Request: &req})
			if err != nil || r.Status != protocol.StatusOK || r.Deleted > 1 {
				t.Errorf("concurrent %s = %+v, %v", op, r, err)
				return
			}
		}
	})
}

func TestTCPConcurrentExecAtomicAcrossShards(t *testing.T) {
	store := storage.NewMemoryStore(64)
	addr := startStoreTCP(t, store)
	peers := make([]*client.Client, 5)
	for i := range peers {
		peers[i] = dialKV(t, addr)
	}
	a, b := []byte("a"), []byte("b")
	shard := func(key []byte) uint64 { h := fnv.New64a(); _, _ = h.Write(key); return h.Sum64() % 64 }
	disjoint := [][]byte{[]byte("c"), []byte("d")}
	shards := map[uint64]bool{}
	for _, key := range [][]byte{a, b, disjoint[0], disjoint[1]} {
		if shards[shard(key)] {
			t.Fatal("fixture requires four distinct shards")
		}
		shards[shard(key)] = true
	}
	for _, key := range [][]byte{a, b} {
		doKV(t, peers[0], protocol.OpSet, protocol.Request{Key: key, Value: []byte("initial")}, protocol.StatusOK)
	}
	runConcurrent(t, len(peers), func(i int) {
		c := peers[i]
		check := func(op protocol.OpCode, req protocol.Request, want protocol.Status) (protocol.Response, bool) {
			r, err := c.Do(protocol.Packet{Op: op, Request: &req})
			if err != nil || r.Status != want {
				t.Errorf("client %d %s: %+v, %v", i, op, r, err)
				return r, false
			}
			return r, true
		}
		for round := range 32 {
			if i == 3 {
				r, ok := check(protocol.OpGet, protocol.Request{Key: a}, protocol.StatusOK)
				if !ok {
					return
				}
				if len(r.Value) == 0 {
					t.Error("empty value while writers are active")
					return
				}
				continue
			}
			if _, ok := check(protocol.OpMulti, protocol.Request{}, protocol.StatusOK); !ok {
				return
			}
			keys := [][]byte{a, b}
			if i == 1 {
				keys[0], keys[1] = keys[1], keys[0]
			}
			if i == 4 {
				keys = disjoint
			}
			for _, key := range keys {
				op, req := protocol.OpGet, protocol.Request{Key: key}
				if i != 2 {
					op = protocol.OpSet
					req.Value = []byte(fmt.Sprintf("%d-%d", i, round))
				}
				if _, ok := check(op, req, protocol.StatusQueued); !ok {
					return
				}
			}
			r, ok := check(protocol.OpExec, protocol.Request{}, protocol.StatusOK)
			if !ok {
				return
			}
			if len(r.BatchResults) != 2 || r.BatchResults[0].Status != protocol.StatusOK || r.BatchResults[1].Status != protocol.StatusOK {
				t.Errorf("unexpected EXEC results: %+v", r.BatchResults)
				return
			}
			if i == 2 && !bytes.Equal(r.BatchResults[0].Value, r.BatchResults[1].Value) {
				t.Errorf("transactional snapshot saw partially committed state: %+v", r.BatchResults)
				return
			}
		}
	})
}

func runConcurrent(t *testing.T, n int, work func(int)) {
	t.Helper()
	var wg sync.WaitGroup
	ready, start := make(chan struct{}, n), make(chan struct{})
	for i := range n {
		wg.Go(func() { ready <- struct{}{}; <-start; work(i) })
	}
	for range n {
		<-ready
	}
	close(start)
	wg.Wait()
}
