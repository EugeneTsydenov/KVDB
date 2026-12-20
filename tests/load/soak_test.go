package load_test

import (
	"context"
	"fmt"
	"net"
	"os"
	"runtime"
	"runtime/debug"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"kvdb/internal/client"
	"kvdb/internal/dedup"
	"kvdb/internal/expiration"
	"kvdb/internal/handler"
	"kvdb/internal/protocol"
	"kvdb/internal/server"
	"kvdb/internal/storage"
)

type soakLatencyWindow struct {
	mu     sync.Mutex
	values []time.Duration
}

func (w *soakLatencyWindow) add(value time.Duration) {
	w.mu.Lock()
	w.values = append(w.values, value)
	w.mu.Unlock()
}

func (w *soakLatencyWindow) snapshotAndReset() []time.Duration {
	w.mu.Lock()
	defer w.mu.Unlock()
	values := append([]time.Duration(nil), w.values...)
	w.values = w.values[:0]
	return values
}

type measuredBatchDeleter struct {
	store   expiration.BatchDeleter
	calls   atomic.Uint64
	deleted atomic.Uint64
}

func (d *measuredBatchDeleter) DeleteExpiredBatch(sampleSize int) int {
	deleted := d.store.DeleteExpiredBatch(sampleSize)
	d.calls.Add(1)
	d.deleted.Add(uint64(deleted))
	return deleted
}

func TestKVDBSoakTTLRetryMemoryAndShutdown(t *testing.T) {
	if os.Getenv("KVDB_SOAK") != "1" {
		t.Skip("set KVDB_SOAK=1 to run the 30-minute KVDB soak test")
	}
	duration := 30 * time.Minute
	if raw := os.Getenv("KVDB_SOAK_DURATION"); raw != "" {
		parsed, err := time.ParseDuration(raw)
		if err != nil || parsed <= 0 {
			t.Fatalf("invalid KVDB_SOAK_DURATION %q", raw)
		}
		duration = parsed
	}
	if duration < 4*time.Second {
		t.Fatalf("KVDB_SOAK_DURATION must be at least 4s to observe TTL cleanup; got %s", duration)
	}
	const clientsCount = 4
	baselineGoroutines := runtime.NumGoroutine()

	probe, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.ParseIP("127.0.0.1"), Port: 0})
	if err != nil {
		t.Fatal(err)
	}
	addr := probe.LocalAddr().String()
	_ = probe.Close()
	store := storage.NewMemoryStore(8)
	for i := 0; i < clientsCount; i++ {
		if err := store.Set(fmt.Sprintf("stable:%d", i), storage.NewStringValue([]byte("permanent")), 0); err != nil {
			t.Fatal(err)
		}
	}
	h, err := handler.New(store)
	if err != nil {
		t.Fatal(err)
	}
	cache, err := dedup.NewCache(dedup.DefaultTTL, dedup.DefaultMaxEntries)
	if err != nil {
		t.Fatal(err)
	}
	srv, err := server.New(addr, h, cache)
	if err != nil {
		t.Fatal(err)
	}
	serviceCtx, stopService := context.WithCancel(context.Background())
	serveDone := make(chan error, 1)
	go func() { serveDone <- srv.Serve(serviceCtx) }()
	deleter := &measuredBatchDeleter{store: store}
	var workerWG sync.WaitGroup
	workerWG.Add(1)
	go expiration.NewWorker(deleter, 256, 100*time.Millisecond).Start(serviceCtx, &workerWG)

	var initialMem runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&initialMem)
	proxy := startPacketLossProxy(t, addr, 37)
	clients := make([]*client.Client, clientsCount)
	for i := range clients {
		c, err := client.New(proxy.conn.LocalAddr().String(), 2*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		clients[i] = c
	}
	loadCtx, stopLoad := context.WithCancel(context.Background())
	var logicalCalls atomic.Uint64
	var failedCalls atomic.Uint64
	var statusOK atomic.Uint64
	var latencyWindow soakLatencyWindow
	var wg sync.WaitGroup
	for clientIndex, c := range clients {
		clientIndex, c := clientIndex, c
		wg.Add(1)
		go func() {
			defer wg.Done()
			var sequence uint64
			for loadCtx.Err() == nil {
				sequence++
				var request protocol.Request
				switch {
				case sequence%20 == 0:
					request = protocol.Request{Header: protocol.Header{Op: protocol.OpKeys}, Pattern: `^stable:`}
				case sequence%10 == 0:
					request = protocol.Request{
						Header: protocol.Header{Op: protocol.OpSet},
						Key:    []byte(fmt.Sprintf("ttl:%d:%d", clientIndex, sequence)),
						Value:  []byte("expires-without-read"), TTLMs: 2500,
					}
				default:
					request = protocol.Request{
						Header: protocol.Header{Op: protocol.OpGet},
						Key:    []byte(fmt.Sprintf("stable:%d", clientIndex)),
					}
				}
				callStarted := time.Now()
				response, doErr := c.Do(request)
				latencyWindow.add(time.Since(callStarted))
				logicalCalls.Add(1)
				if doErr != nil || response.Status != protocol.StatusOK {
					failedCalls.Add(1)
				} else {
					statusOK.Add(1)
				}
				time.Sleep(10 * time.Millisecond)
			}
		}()
	}

	loadTimer := time.NewTimer(duration)
	metricsTicker := time.NewTicker(time.Minute)
	started := time.Now()
	for {
		select {
		case <-loadTimer.C:
			stopLoad()
			goto loadStopped
		case <-metricsTicker.C:
			var mem runtime.MemStats
			runtime.ReadMemStats(&mem)
			latencies := latencyWindow.snapshotAndReset()
			sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
			t.Logf("closed-loop soak elapsed=%s logical_Do=%d udp_datagrams=%d retry_sends=%d dropped_responses=%d status_ok=%d failures=%d cache_len=%d worker_batches=%d expired_deleted=%d goroutines=%d heap_alloc=%d heap_sys=%d num_gc=%d window_samples=%d p99=%s",
				time.Since(started).Round(time.Second), logicalCalls.Load(), proxy.forwarded.Load(),
				proxy.forwarded.Load()-logicalCalls.Load(), proxy.dropped.Load(), statusOK.Load(), failedCalls.Load(), cache.Len(),
				deleter.calls.Load(), deleter.deleted.Load(), runtime.NumGoroutine(), mem.HeapAlloc, mem.HeapSys, mem.NumGC,
				len(latencies), percentile(latencies, 99))
		}
	}

loadStopped:
	metricsTicker.Stop()
	if !loadTimer.Stop() {
		select {
		case <-loadTimer.C:
		default:
		}
	}
	stopped := make(chan struct{})
	go func() { wg.Wait(); close(stopped) }()
	select {
	case <-stopped:
	case <-time.After(5 * time.Second):
		t.Fatal("load generators did not stop")
	}
	for _, c := range clients {
		if err := c.Close(); err != nil {
			t.Errorf("Client.Close: %v", err)
		}
	}
	proxy.Close()

	stopService()
	_ = srv.Close()
	select {
	case serveErr := <-serveDone:
		if serveErr != nil {
			t.Errorf("Serve: %v", serveErr)
		}
	case <-time.After(3 * time.Second):
		t.Error("server did not stop")
	}
	workerStopped := make(chan struct{})
	go func() { workerWG.Wait(); close(workerStopped) }()
	select {
	case <-workerStopped:
	case <-time.After(3 * time.Second):
		t.Error("expiration worker did not stop")
	}

	for i := 0; i < clientsCount; i++ {
		value, err := store.Get(fmt.Sprintf("stable:%d", i))
		if err != nil || string(value.Data) != "permanent" {
			t.Errorf("persistent key stable:%d = %q, err=%v", i, value.Data, err)
		}
	}
	if logicalCalls.Load() == 0 || proxy.dropped.Load() == 0 || deleter.deleted.Load() == 0 {
		t.Fatalf("soak did not exercise all paths: calls=%d dropped=%d expired-deleted=%d", logicalCalls.Load(), proxy.dropped.Load(), deleter.deleted.Load())
	}
	if failedCalls.Load() != 0 {
		t.Errorf("transport or command failures during soak: %d", failedCalls.Load())
	}
	if cache.Len() > dedup.DefaultMaxEntries {
		t.Errorf("dedup cache length %d exceeds configured max %d", cache.Len(), dedup.DefaultMaxEntries)
	}

	runtime.GC()
	debug.FreeOSMemory()
	var finalMem runtime.MemStats
	runtime.ReadMemStats(&finalMem)
	finalGoroutines := runtime.NumGoroutine()
	finalLatencies := latencyWindow.snapshotAndReset()
	sort.Slice(finalLatencies, func(i, j int) bool { return finalLatencies[i] < finalLatencies[j] })
	t.Logf("soak final duration=%s logical_Do=%d udp_datagrams=%d retries=%d dropped_responses=%d status_ok=%d cache_len=%d expired_deleted=%d goroutines_before=%d goroutines_after=%d heap_alloc_before=%d heap_alloc_after_gc=%d heap_sys=%d num_gc=%d final_window_samples=%d final_window_p99=%s",
		time.Since(started).Round(time.Second), logicalCalls.Load(), proxy.forwarded.Load(),
		proxy.forwarded.Load()-logicalCalls.Load(), proxy.dropped.Load(), statusOK.Load(), cache.Len(), deleter.deleted.Load(),
		baselineGoroutines, finalGoroutines, initialMem.HeapAlloc, finalMem.HeapAlloc, finalMem.HeapSys, finalMem.NumGC,
		len(finalLatencies), percentile(finalLatencies, 99))
	if finalMem.HeapAlloc > initialMem.HeapAlloc+(64<<20) {
		t.Errorf("post-GC heap grew by more than 64 MiB: before=%d after=%d", initialMem.HeapAlloc, finalMem.HeapAlloc)
	}
	if finalGoroutines > baselineGoroutines+8 {
		t.Errorf("possible goroutine leak: before=%d after=%d", baselineGoroutines, finalGoroutines)
	}
}
