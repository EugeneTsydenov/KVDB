package load_test

import (
	"context"
	"fmt"
	"math/rand"
	"net"
	"os"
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

type packetLossProxy struct {
	conn      *net.UDPConn
	backend   *net.UDPAddr
	dropEvery uint64
	forwarded atomic.Uint64
	dropped   atomic.Uint64
	stop      chan struct{}
	wg        sync.WaitGroup
	closeOnce sync.Once
}

func startPacketLossProxy(t *testing.T, backendAddr string, dropEvery uint64) *packetLossProxy {
	t.Helper()
	backend, err := net.ResolveUDPAddr("udp", backendAddr)
	if err != nil {
		t.Fatal(err)
	}
	conn, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.ParseIP("127.0.0.1"), Port: 0})
	if err != nil {
		t.Fatal(err)
	}
	p := &packetLossProxy{
		conn: conn, backend: backend, dropEvery: dropEvery, stop: make(chan struct{}),
	}
	p.wg.Add(1)
	go p.serve()
	t.Cleanup(p.Close)
	return p
}

func (p *packetLossProxy) Close() {
	p.closeOnce.Do(func() {
		close(p.stop)
		_ = p.conn.Close()
	})
	p.wg.Wait()
}

func (p *packetLossProxy) serve() {
	defer p.wg.Done()
	buf := make([]byte, protocol.MaxPacketSize+1)
	for {
		n, clientAddr, err := p.conn.ReadFromUDP(buf)
		if err != nil {
			select {
			case <-p.stop:
				return
			default:
				continue
			}
		}
		request := append([]byte(nil), buf[:n]...)
		sequence := p.forwarded.Add(1)
		p.wg.Add(1)
		go func(addr *net.UDPAddr, data []byte, packetSequence uint64) {
			defer p.wg.Done()
			backendConn, err := net.DialUDP("udp", nil, p.backend)
			if err != nil {
				return
			}
			defer backendConn.Close()
			_ = backendConn.SetDeadline(time.Now().Add(2 * time.Second))
			if _, err := backendConn.Write(data); err != nil {
				return
			}
			response := make([]byte, protocol.MaxPacketSize+1)
			n, err := backendConn.Read(response)
			if err != nil {
				return
			}
			if p.dropEvery > 0 && packetSequence%p.dropEvery == 0 {
				p.dropped.Add(1)
				return
			}
			_, _ = p.conn.WriteToUDP(response[:n], addr)
		}(clientAddr, request, sequence)
	}
}

func startLoadKVDB(t *testing.T) (string, *storage.MemoryStore, *dedup.Cache) {
	t.Helper()
	probe, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.ParseIP("127.0.0.1"), Port: 0})
	if err != nil {
		t.Fatal(err)
	}
	addr := probe.LocalAddr().String()
	_ = probe.Close()

	store := storage.NewMemoryStore(8)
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
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- srv.Serve(ctx) }()
	var workerWG sync.WaitGroup
	workerWG.Add(1)
	go expiration.NewWorker(store, 256, 100*time.Millisecond).Start(ctx, &workerWG)
	t.Cleanup(func() {
		cancel()
		_ = srv.Close()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("Serve: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Error("Serve did not stop")
		}
		workerDone := make(chan struct{})
		go func() { workerWG.Wait(); close(workerDone) }()
		select {
		case <-workerDone:
		case <-time.After(2 * time.Second):
			t.Error("expiration worker did not stop")
		}
	})
	return addr, store, cache
}

func TestUDPClosedLoopLoadWithControlledResponseLoss(t *testing.T) {
	if os.Getenv("KVDB_LOAD") != "1" {
		t.Skip("set KVDB_LOAD=1 to run the UDP load profile")
	}
	duration := 2 * time.Second
	if raw := os.Getenv("KVDB_LOAD_DURATION"); raw != "" {
		parsed, err := time.ParseDuration(raw)
		if err != nil || parsed <= 0 {
			t.Fatalf("invalid KVDB_LOAD_DURATION %q", raw)
		}
		duration = parsed
	}

	profiles := []struct {
		name        string
		setPercent  int
		keysPercent int
	}{
		{name: "get_heavy", setPercent: 0, keysPercent: 1},
		{name: "get_set_mix", setPercent: 20, keysPercent: 1},
	}
	for _, clientCount := range []int{1, 8, 32} {
		for _, profile := range profiles {
			clientCount, profile := clientCount, profile
			t.Run(fmt.Sprintf("clients_%d/%s", clientCount, profile.name), func(t *testing.T) {
				serverAddr, store, _ := startLoadKVDB(t)
				proxy := startPacketLossProxy(t, serverAddr, 29)
				for i := 0; i < 64; i++ {
					if err := store.Set(fmt.Sprintf("load:%02d", i), storage.NewStringValue([]byte("seed")), 0); err != nil {
						t.Fatal(err)
					}
				}
				clients := make([]*client.Client, clientCount)
				for i := range clients {
					c, err := client.New(proxy.conn.LocalAddr().String(), 2*time.Second)
					if err != nil {
						t.Fatal(err)
					}
					clients[i] = c
				}
				defer func() {
					for _, c := range clients {
						_ = c.Close()
					}
				}()

				type clientResult struct {
					latencies []time.Duration
					err       error
					statuses  map[protocol.Status]int
				}
				results := make(chan clientResult, clientCount)
				start := time.Now()
				var wg sync.WaitGroup
				for clientIndex, c := range clients {
					clientIndex, c := clientIndex, c
					wg.Add(1)
					go func() {
						defer wg.Done()
						rng := rand.New(rand.NewSource(int64(20261202 + clientIndex)))
						result := clientResult{statuses: make(map[protocol.Status]int)}
						for time.Since(start) < duration {
							key := fmt.Sprintf("load:%02d", rng.Intn(64))
							request := protocol.Request{Header: protocol.Header{Op: protocol.OpGet}, Key: []byte(key)}
							wantStatus := protocol.StatusOK
							pick := rng.Intn(100)
							switch {
							case pick < profile.setPercent:
								request.Header.Op = protocol.OpSet
								request.Value = []byte(fmt.Sprintf("client-%d-%d", clientIndex, rng.Int()))
							case pick < profile.setPercent+profile.keysPercent:
								request.Header.Op = protocol.OpKeys
								request.Key = nil
								request.Pattern = `^load:`
							default:
								if rng.Intn(100) < 5 {
									request.Key = []byte(fmt.Sprintf("missing:%02d", rng.Intn(64)))
									wantStatus = protocol.StatusNotFound
								}
							}
							callStart := time.Now()
							response, err := c.Do(request)
							result.latencies = append(result.latencies, time.Since(callStart))
							if err != nil {
								result.err = fmt.Errorf("client %d Do: %w", clientIndex, err)
								break
							}
							result.statuses[response.Status]++
							if response.Status != wantStatus {
								result.err = fmt.Errorf("client %d unexpected status %s for %s (want %s)", clientIndex, response.Status, request.Header.Op, wantStatus)
								break
							}
						}
						results <- result
					}()
				}
				wg.Wait()
				close(results)
				var latencies []time.Duration
				statuses := make(map[protocol.Status]int)
				for result := range results {
					if result.err != nil {
						t.Error(result.err)
					}
					latencies = append(latencies, result.latencies...)
					for status, count := range result.statuses {
						statuses[status] += count
					}
				}
				if len(latencies) == 0 {
					t.Fatal("load generated no logical operations")
				}
				sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
				logical := len(latencies)
				udpSends := int(proxy.forwarded.Load())
				if udpSends < logical {
					t.Fatalf("UDP datagrams=%d fewer than logical Client.Do calls=%d", udpSends, logical)
				}
				if dropped := proxy.dropped.Load(); dropped == 0 {
					t.Fatal("proxy did not drop any response; retry path was not exercised")
				}
				actualDuration := time.Since(start)
				fmt.Printf("closed-loop profile=%s clients=%d duration=%s logical_Do=%d ops_per_second=%.1f udp_datagrams=%d retries=%d dropped_responses=%d statuses=%v p50=%s p95=%s p99=%s\n",
					profile.name, clientCount, duration, logical, float64(logical)/actualDuration.Seconds(), udpSends, udpSends-logical, proxy.dropped.Load(), statuses,
					percentile(latencies, 50), percentile(latencies, 95), percentile(latencies, 99))
				for i := 0; i < 64; i++ {
					if _, err := store.Get(fmt.Sprintf("load:%02d", i)); err != nil {
						t.Fatalf("post-load key load:%02d missing: %v", i, err)
					}
				}
			})
		}
	}
}

func percentile(values []time.Duration, percent int) time.Duration {
	if len(values) == 0 {
		return 0
	}
	index := (len(values) - 1) * percent / 100
	return values[index]
}
