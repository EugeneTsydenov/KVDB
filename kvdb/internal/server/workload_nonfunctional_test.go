//go:build nonfunctional && linux

package server

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"kvdb/internal/client"
	"kvdb/internal/expiration"
	"kvdb/internal/handler"
	p "kvdb/internal/protocol"
	"kvdb/internal/storage"
)

const workloadTimeout = time.Second

func loadInt(t *testing.T, name string, defaultValue, maxValue int) int {
	t.Helper()
	raw := os.Getenv(name)
	if raw == "" {
		return defaultValue
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < 1 || n > maxValue {
		t.Fatalf("%s=%q must be between 1 and %d", name, raw, maxValue)
	}
	return n
}

type resourceSample struct {
	heap, rssKiB                       uint64
	goroutines, fds, connections, keys int
	cpu                                time.Duration
}

func sampleResources(t *testing.T, s *Server, store *storage.MemoryStore, collect bool) resourceSample {
	t.Helper()
	if collect {
		runtime.GC()
	}
	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)
	fds, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		t.Fatal(err)
	}
	status, err := os.ReadFile("/proc/self/status")
	if err != nil {
		t.Fatal(err)
	}
	var rss uint64
	for _, line := range strings.Split(string(status), "\n") {
		if strings.HasPrefix(line, "VmRSS:") {
			if _, err := fmt.Sscanf(line, "VmRSS: %d kB", &rss); err != nil {
				t.Fatal(err)
			}
			break
		}
	}
	if rss == 0 {
		t.Fatal("missing process RSS")
	}
	var usage syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &usage); err != nil {
		t.Fatal(err)
	}
	s.mu.Lock()
	active := len(s.conns)
	s.mu.Unlock()
	keys, err := store.Keys("")
	if err != nil {
		t.Fatal(err)
	}
	return resourceSample{mem.HeapAlloc, rss, runtime.NumGoroutine(), len(fds), active, len(keys), time.Duration(usage.Utime.Nano() + usage.Stime.Nano())}
}

func createWorkloadServer(t *testing.T, maxConnections int) (*Server, string, *storage.MemoryStore) {
	t.Helper()
	store := storage.NewMemoryStore(64)
	h, err := handler.New(store)
	if err != nil {
		t.Fatal(err)
	}
	s, addr, _, _ := startTCP(t, h, Config{MaxConnections: maxConnections, IdleTimeout: 5 * time.Second})
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Add(1)
	go expiration.NewWorker(store, 256, 20*time.Millisecond).Start(ctx, &wg)
	t.Cleanup(func() { cancel(); wg.Wait() })
	return s, addr, store
}

type workloadStats struct {
	attempted, success, statusErrors, exchangeErrors, timeouts, connectErrors int
	samples                                                                   []time.Duration
	first                                                                     error
}

func (s *workloadStats) record(err error) {
	if s.first == nil {
		s.first = err
	}
}

func (s *workloadStats) request(c *client.Client, op p.OpCode, req p.Request, check func(p.Response) error) bool {
	started := time.Now()
	r, err := c.Do(p.Packet{Op: op, Request: &req})
	s.samples = append(s.samples, time.Since(started))
	s.attempted++
	if err != nil {
		s.exchangeErrors++
		if errors.Is(err, client.ErrRequestTimeout) {
			s.timeouts++
		}
		s.record(fmt.Errorf("%s exchange: %w", op, err))
		return false
	}
	if err := check(r); err != nil {
		s.statusErrors++
		s.record(fmt.Errorf("%s response: %w", op, err))
		return false
	}
	s.success++
	return true
}

func statusIs(want p.Status) func(p.Response) error {
	return func(r p.Response) error {
		if r.Status != want {
			return fmt.Errorf("status %s, expected %s", r.Status, want)
		}
		return nil
	}
}

func valueIs(value string) func(p.Response) error {
	return func(r p.Response) error {
		if r.Status != p.StatusOK || string(r.Value) != value {
			return fmt.Errorf("status %s value %q, want OK and %q", r.Status, r.Value, value)
		}
		return nil
	}
}

func resultsAre(ops []p.OpCode, statuses []p.Status, value string) func(p.Response) error {
	return func(r p.Response) error {
		if r.Status != p.StatusOK || len(r.BatchResults) != len(ops) {
			return fmt.Errorf("unexpected grouped response: %+v", r)
		}
		for i, item := range r.BatchResults {
			if item.Op != ops[i] || item.Status != statuses[i] || (item.Op == p.OpGet && item.Status == p.StatusOK && string(item.Value) != value) {
				return fmt.Errorf("incorrect result %d: %+v", i, item)
			}
			if item.Op == p.OpDel && item.Status == p.StatusOK && item.Deleted != 1 {
				return fmt.Errorf("expected one deletion in result %d: %+v", i, item)
			}
		}
		return nil
	}
}

func runWorkload(ctx context.Context, addr, profile string, clients, iterations, keyCount int) workloadStats {
	start, ready := make(chan struct{}), make(chan struct{}, clients)
	reports := make(chan workloadStats, clients)
	for worker := range clients {
		go func() {
			stats := workloadStats{}
			c, err := client.New(addr, workloadTimeout)
			ready <- struct{}{}
			<-start
			if err != nil {
				stats.connectErrors++
				stats.record(err)
				reports <- stats
				return
			}
			defer func() { _ = c.Close(); reports <- stats }()
			for i := range iterations {
				if ctx.Err() != nil {
					return
				}
				key := []byte(fmt.Sprintf("work:%04d/%02d", worker, i%8))
				value := fmt.Sprintf("%02d/%02d/%04d", worker, i%8, i)
				put := p.Request{Key: key, Value: []byte(value)}
				get := p.Request{Key: key}
				request := func(op p.OpCode, req p.Request, want p.Status) bool { return stats.request(c, op, req, statusIs(want)) }
				batch := func() bool {
					req := p.Request{BatchItems: []p.BatchItem{
						{Op: p.OpSet, Key: key, Value: []byte(value)}, {Op: p.OpGet, Key: key}, {Op: p.OpDel, Key: key},
					}}
					return stats.request(c, p.OpBatch, req, resultsAre([]p.OpCode{p.OpSet, p.OpGet, p.OpDel}, []p.Status{p.StatusOK, p.StatusOK, p.StatusOK}, value))
				}
				tx := func() bool {
					return request(p.OpMulti, p.Request{}, p.StatusOK) &&
						request(p.OpSet, put, p.StatusQueued) && request(p.OpGet, get, p.StatusQueued) &&
						stats.request(c, p.OpExec, p.Request{}, resultsAre([]p.OpCode{p.OpSet, p.OpGet}, []p.Status{p.StatusOK, p.StatusOK}, value))
				}
				var ok bool
				switch profile {
				case "ttl":
					put.TTLMs = 30000
					ok = request(p.OpSet, put, p.StatusOK) && stats.request(c, p.OpGet, get, valueIs(value)) &&
						request(p.OpExpire, p.Request{Key: key, TTLMs: 30000}, p.StatusOK) &&
						stats.request(c, p.OpTTL, get, func(r p.Response) error {
							if r.Status != p.StatusOK || r.TTLMs <= 0 || r.TTLMs > 30000 {
								return fmt.Errorf("TTL: %+v", r)
							}
							return nil
						})
				case "batch":
					ok = batch()
				case "exec":
					ok = tx()
				case "keys":
					ok = stats.request(c, p.OpKeys, p.Request{Pattern: "^catalog/"}, func(r p.Response) error {
						if r.Status != p.StatusOK || len(r.Keys) != keyCount || string(r.Keys[0]) != "catalog/00000" || string(r.Keys[keyCount-1]) != fmt.Sprintf("catalog/%05d", keyCount-1) {
							return fmt.Errorf("KEYS: status %s, count %d want %d", r.Status, len(r.Keys), keyCount)
						}
						return nil
					})
				case "soak":
					switch i % 5 {
					case 0:
						// Fixed keys, short TTL and no read before the sweep: active expiry is possible.
						put.Key = []byte(fmt.Sprintf("short:%04d", worker))
						put.TTLMs = 30000
						ok = request(p.OpSet, put, p.StatusOK) && request(p.OpExpire, p.Request{Key: put.Key, TTLMs: 3}, p.StatusOK)
					case 1:
						ok = request(p.OpSetNX, put, p.StatusOK) && request(p.OpSetNX, put, p.StatusNotSet) &&
							stats.request(c, p.OpGet, get, valueIs(value)) && request(p.OpDel, get, p.StatusOK)
					case 2:
						ok = batch()
					case 3:
						ok = tx() && request(p.OpDel, get, p.StatusOK)
					case 4:
						ok = request(p.OpMulti, p.Request{}, p.StatusOK) && request(p.OpSet, put, p.StatusQueued) &&
							request(p.OpDiscard, p.Request{}, p.StatusOK) && request(p.OpGet, get, p.StatusNotFound)
					}
				}
				if !ok {
					return
				}
			}
		}()
	}
	for range clients {
		<-ready
	}
	close(start)
	var total workloadStats
	for range clients {
		total.merge(<-reports)
	}
	return total
}

func (s *workloadStats) merge(r workloadStats) {
	s.attempted += r.attempted
	s.success += r.success
	s.statusErrors += r.statusErrors
	s.exchangeErrors += r.exchangeErrors
	s.timeouts += r.timeouts
	s.connectErrors += r.connectErrors
	s.samples = append(s.samples, r.samples...)
	s.record(r.first)
}

func (s workloadStats) report(t *testing.T, elapsed time.Duration) {
	t.Helper()
	if s.attempted == 0 {
		t.Errorf("no workload requests attempted: %v", s.first)
		return
	}
	slices.Sort(s.samples)
	q := func(percent int) time.Duration { return s.samples[(len(s.samples)*percent+99)/100-1] }
	t.Logf("elapsed=%s attempted=%d successful=%d attempted_rps=%.1f successful_rps=%.1f p50=%s p95=%s p99=%s response_errors=%d exchange_errors=%d timeouts=%d connect_errors=%d", elapsed, s.attempted, s.success, float64(s.attempted)/elapsed.Seconds(), float64(s.success)/elapsed.Seconds(), q(50), q(95), q(99), s.statusErrors, s.exchangeErrors, s.timeouts, s.connectErrors)
	if s.first != nil {
		t.Errorf("workload error: %v", s.first)
	}
}

func TestNonfunctionalLoad(t *testing.T) {
	clients := loadInt(t, "KVDB_LOAD_CLIENTS", 8, 128)
	iterations := loadInt(t, "KVDB_LOAD_ITERATIONS", 80, 1000)
	for _, profile := range []string{"ttl", "batch", "exec", "keys"} {
		counts := []int{0}
		if profile == "keys" {
			counts = []int{100, 2000}
		}
		for _, keys := range counts {
			t.Run(fmt.Sprintf("%s/%d", profile, keys), func(t *testing.T) {
				s, addr, store := createWorkloadServer(t, clients+2)
				for i := range keys {
					if err := store.Set(fmt.Sprintf("catalog/%05d", i), storage.NewStringValue(nil), 0); err != nil {
						t.Fatal(err)
					}
				}
				before := sampleResources(t, s, store, true)
				ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
				defer cancel()
				started := time.Now()
				results := runWorkload(ctx, addr, profile, clients, iterations, keys)
				results.report(t, time.Since(started))
				requestsPerIteration := map[string]int{"ttl": 4, "batch": 1, "exec": 4, "keys": 1}[profile]
				if want := clients * iterations * requestsPerIteration; results.attempted != want || results.success != want {
					t.Errorf("attempted %d successful %d, want %d", results.attempted, results.success, want)
				}
				waitConnections(t, s, 0)
				after := sampleResources(t, s, store, true)
				t.Logf("clients=%d before=%+v after=%+v CPU=%s (server and driver share process)", clients, before, after, after.cpu-before.cpu)
			})
		}
	}
}

func TestNonfunctionalSoak(t *testing.T) {
	clients := loadInt(t, "KVDB_SOAK_CLIENTS", 6, 32)
	seconds := loadInt(t, "KVDB_SOAK_SECONDS", 8, 1800)
	s, addr, store := createWorkloadServer(t, clients+2)
	// Warm up Go network polling and the workload's allocation paths.
	for range 2 {
		warm, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		stats := runWorkload(warm, addr, "soak", clients, 10, 0)
		cancel()
		if stats.first != nil || stats.success == 0 {
			t.Fatalf("warm-up: %v", stats.first)
		}
		waitConnections(t, s, 0)
	}
	baseline := sampleResources(t, s, store, true)
	t.Logf("baseline=%+v (heap bytes, RSS KiB, process CPU)", baseline)
	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(seconds)*time.Second)
	defer cancel()
	var total workloadStats
	rng := rand.New(rand.NewSource(139))
	seen := int64(0)
	started, lastSample := time.Now(), time.Now()
	cycles := 0
	for ctx.Err() == nil {
		batch := runWorkload(ctx, addr, "soak", clients, 20, 0)
		// A fixed-size reservoir gives early and late requests equal weight.
		for _, latency := range batch.samples {
			seen++
			if len(total.samples) < 16384 {
				total.samples = append(total.samples, latency)
			} else if replace := rng.Int63n(seen); replace < int64(len(total.samples)) {
				total.samples[replace] = latency
			}
		}
		batch.samples = nil
		total.merge(batch)
		if batch.first != nil {
			break
		}
		cycles++
		waitConnections(t, s, 0)
		if time.Since(lastSample) >= time.Second {
			sample := sampleResources(t, s, store, true)
			t.Logf("cycle=%d sample=%+v", cycles, sample)
			checkQuiescentResources(t, baseline, sample, clients)
			lastSample = time.Now()
		}
	}
	total.report(t, time.Since(started))
	if cycles < 2 {
		t.Fatalf("soak completed %d reconnect cycles, want at least 2", cycles)
	}
	waitConnections(t, s, 0)
	final := sampleResources(t, s, store, true)
	t.Logf("cycles=%d sampled_latencies=%d final=%+v CPU=%s", cycles, len(total.samples), final, final.cpu-baseline.cpu)
	// RSS is allocator- and OS-dependent. Gate quiescent resource deltas instead.
	checkQuiescentResources(t, baseline, final, clients)
}

func checkQuiescentResources(t *testing.T, baseline, sample resourceSample, maxKeys int) {
	t.Helper()
	if sample.connections != 0 || sample.keys > maxKeys || sample.fds > baseline.fds+2 ||
		sample.goroutines > baseline.goroutines+2 || sample.heap > baseline.heap+4<<20 {
		t.Fatalf("resources did not return to configured quiescent envelope: baseline=%+v sample=%+v", baseline, sample)
	}
}
