package server

import (
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	"kvdb/internal/handler"
	"kvdb/internal/protocol"
	"kvdb/internal/protocol/pb"
	"kvdb/internal/storage"
)

func newTCPHandler(t *testing.T) *handler.Handler {
	t.Helper()
	h, err := handler.New(storage.NewMemoryStore(64))
	if err != nil {
		t.Fatal(err)
	}
	return h
}

func waitConnections(t *testing.T, s *Server, want int) {
	t.Helper()
	timer := time.NewTimer(networkWait)
	defer timer.Stop()
	poll := time.NewTicker(time.Millisecond)
	defer poll.Stop()
	for {
		s.mu.Lock()
		n := len(s.conns)
		s.mu.Unlock()
		if n == want {
			return
		}
		select {
		case <-poll.C:
		case <-timer.C:
			t.Fatalf("active connections = %d, want %d", n, want)
		}
	}
}

func TestTCPConnectionLimitAndSlotRelease(t *testing.T) {
	for _, mode := range []string{"EOF", "bad frame", "idle timeout"} {
		t.Run(mode, func(t *testing.T) {
			idle := DefaultIdleTimeout
			if mode == "idle timeout" {
				idle = 300 * time.Millisecond
			}
			s, addr, _, _ := startTCP(t, newTCPHandler(t), Config{MaxConnections: 1, IdleTimeout: idle})
			c := dialWire(t, addr)
			ping := protocol.OpPing.ToPbOperation()
			sendRequest(t, c, 1, ping, &pb.Request{})
			expectWire(t, c, 1, ping, protocol.StatusOK)
			overflow := dialWire(t, addr)
			expectTCPClosed(t, overflow)
			sendRequest(t, c, 2, ping, &pb.Request{})
			expectWire(t, c, 2, ping, protocol.StatusOK)
			switch mode {
			case "EOF":
				if err := c.CloseWrite(); err != nil {
					t.Fatal(err)
				}
			case "bad frame":
				writeWire(t, c, []byte{0, 0, 0, 0})
			}
			expectTCPClosed(t, c)
			waitConnections(t, s, 0)
			doKV(t, dialKV(t, addr), protocol.OpPing, protocol.Request{}, protocol.StatusOK)
		})
	}
}

func TestTCPConcurrentAdmissionRespectsConnectionLimit(t *testing.T) {
	const limit, contenders = 3, 10
	_, addr, _, _ := startTCP(t, newTCPHandler(t), Config{MaxConnections: limit, IdleTimeout: DefaultIdleTimeout})
	type admitted struct {
		accepted bool
		err      error
	}
	outcomes := make(chan admitted, contenders)
	var start, release = make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	t.Cleanup(unblock)
	ping := protocol.OpPing.ToPbOperation()
	wire := requestWire(t, 1, ping, &pb.Request{})
	var wg sync.WaitGroup
	for range contenders {
		wg.Go(func() {
			<-start
			c, err := net.DialTimeout("tcp", addr, networkWait)
			if err != nil {
				outcomes <- admitted{err: err}
				return
			}
			defer c.Close()
			if err = c.SetDeadline(time.Now().Add(networkWait)); err != nil {
				outcomes <- admitted{err: err}
				return
			}
			if err = protocol.WriteFrame(c, wire); err == nil {
				var data []byte
				data, err = protocol.ReadFrame(c)
				if err == nil {
					p, err := protocol.Decode(data)
					if err != nil || p.GetRequestId() != 1 || p.GetOp() != ping || p.GetResponse().GetStatus() != protocol.StatusOK.ToPbStatus() {
						outcomes <- admitted{err: errors.New("invalid PING response")}
						return
					}
					outcomes <- admitted{accepted: true}
					<-release
					return
				}
			}
			if !peerClosed(err) {
				outcomes <- admitted{err: err}
				return
			}
			outcomes <- admitted{}
		})
	}
	close(start)
	defer func() { unblock(); wg.Wait() }()
	count := 0
	for range contenders {
		result := <-outcomes
		if result.err != nil {
			t.Fatal(result.err)
		}
		if result.accepted {
			count++
		}
	}
	if count != limit {
		t.Fatalf("admitted %d connections, want %d", count, limit)
	}
}

type gatedTCPHandler struct {
	Handler
	entered, release, returned chan struct{}
}

func (h *gatedTCPHandler) Handle(p protocol.Packet) protocol.Response {
	if p.Op == protocol.OpSet && string(p.Request.Key) == "blocked" {
		close(h.entered)
		<-h.release
		defer close(h.returned)
	}
	return h.Handler.Handle(p)
}

func newGatedTCP(t *testing.T) (*gatedTCPHandler, func()) {
	t.Helper()
	h := &gatedTCPHandler{Handler: newTCPHandler(t), entered: make(chan struct{}), release: make(chan struct{}), returned: make(chan struct{})}
	return h, sync.OnceFunc(func() { close(h.release) })
}

func waitSignal(t *testing.T, signal <-chan struct{}, message string) {
	t.Helper()
	select {
	case <-signal:
	case <-time.After(networkWait):
		t.Fatal(message)
	}
}

func TestTCPIdleDeadlineResetsAndCoversPartialFrame(t *testing.T) {
	const idle = 400 * time.Millisecond
	_, addr, _, _ := startTCP(t, newTCPHandler(t), Config{MaxConnections: 4, IdleTimeout: idle})
	c := dialWire(t, addr)
	ping := protocol.OpPing.ToPbOperation()
	sendRequest(t, c, 1, ping, &pb.Request{})
	expectWire(t, c, 1, ping, protocol.StatusOK)
	// Each gap fits the idle window, but the elapsed time since request 1 does not.
	for id := uint64(2); id <= 3; id++ {
		awaitTick(t, 240*time.Millisecond)
		sendRequest(t, c, id, ping, &pb.Request{})
		expectWire(t, c, id, ping, protocol.StatusOK)
	}
	writeWire(t, c, []byte{0, 0, 0, 9, 1})
	expectTCPClosed(t, c)
}

func TestTCPIdleDoesNotInterruptRunningHandler(t *testing.T) {
	const idle = 80 * time.Millisecond
	h, release := newGatedTCP(t)
	_, addr, _, _ := startTCP(t, h, Config{MaxConnections: 4, IdleTimeout: idle})
	t.Cleanup(release)
	c := dialWire(t, addr)
	set := protocol.OpSet.ToPbOperation()
	sendRequest(t, c, 1, set, &pb.Request{Key: []byte("blocked")})
	waitSignal(t, h.entered, "Handler did not enter SET")
	awaitTick(t, 2*idle)
	release()
	expectWire(t, c, 1, set, protocol.StatusOK)
}

func TestTCPGracefulShutdownDrainsActiveAndClosesIdle(t *testing.T) {
	h, release := newGatedTCP(t)
	s, addr, cancel, served := startTCP(t, h, Config{MaxConnections: 8, IdleTimeout: DefaultIdleTimeout})
	t.Cleanup(release)
	working, idle := dialWire(t, addr), dialWire(t, addr)
	set, multi := protocol.OpSet.ToPbOperation(), protocol.OpMulti.ToPbOperation()
	sendRequest(t, idle, 1, multi, &pb.Request{})
	expectWire(t, idle, 1, multi, protocol.StatusOK)
	sendRequest(t, idle, 2, set, &pb.Request{Key: []byte("abandoned"), Value: []byte("x")})
	expectWire(t, idle, 2, set, protocol.StatusQueued)
	sendRequest(t, working, 1, set, &pb.Request{Key: []byte("blocked"), Value: []byte("done")})
	waitSignal(t, h.entered, "Handler did not enter SET")
	cancel()
	expectTCPClosed(t, idle)
	if c, err := net.DialTimeout("tcp", addr, networkWait); err == nil {
		_ = c.Close()
		t.Fatal("listener accepted after idle closure")
	}
	results := make(chan error, 2)
	for range 2 {
		go func() { results <- s.Close() }()
	}
	sendRequest(t, working, 2, set, &pb.Request{Key: []byte("late"), Value: []byte("unexpected")})
	release()
	expectWire(t, working, 1, set, protocol.StatusOK)
	expectTCPClosed(t, working)
	for range 2 {
		waitShutdownResult(t, results, nil)
	}
	waitShutdownResult(t, served, nil)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"late", "abandoned", "blocked"} {
		got := h.Handler.Handle(protocol.Packet{Op: protocol.OpGet, Request: &protocol.Request{Key: []byte(key)}})
		if key == "blocked" {
			if got.Status != protocol.StatusOK || string(got.Value) != "done" {
				t.Fatalf("in-flight command lost: %+v", got)
			}
		} else if got.Status != protocol.StatusNotFound {
			t.Fatalf("shutdown ran %s: %+v", key, got)
		}
	}
	waitConnections(t, s, 0)
}

func waitShutdownResult(t *testing.T, done <-chan error, want error) {
	t.Helper()
	select {
	case err := <-done:
		if !errors.Is(err, want) {
			t.Fatalf("shutdown error = %v, want %v", err, want)
		}
	case <-time.After(shutdownTimeout + networkWait):
		t.Fatal("shutdown did not return")
	}
}

func TestTCPShutdownDeadlineForcesBusyConnection(t *testing.T) {
	h, release := newGatedTCP(t)
	s, addr, cancel, served := startTCP(t, h, Config{MaxConnections: 4, IdleTimeout: DefaultIdleTimeout})
	t.Cleanup(release)
	c := dialWire(t, addr)
	sendRequest(t, c, 1, protocol.OpSet.ToPbOperation(), &pb.Request{Key: []byte("blocked")})
	waitSignal(t, h.entered, "Handler did not enter SET")
	if err := c.SetReadDeadline(time.Now().Add(shutdownTimeout + networkWait)); err != nil {
		t.Fatal(err)
	}
	started := time.Now()
	cancel()
	expectTCPClosed(t, c)
	if elapsed := time.Since(started); elapsed < shutdownTimeout {
		t.Fatalf("busy connection closed after %s", elapsed)
	}
	waitShutdownResult(t, served, context.DeadlineExceeded)
	release()
	waitSignal(t, h.returned, "released Handler did not return")
	waitConnections(t, s, 0)
}
