package server

import (
	"bytes"
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"kvdb/internal/dedup"
	"kvdb/internal/handler"
	"kvdb/internal/protocol"
	"kvdb/internal/storage"
)

func TestDedupCacheSaturationAndRecoveryOverLoopbackUDP(t *testing.T) {
	t.Parallel()
	store := storage.NewMemoryStore(8)
	h, err := handler.New(store)
	if err != nil {
		t.Fatal(err)
	}
	const retention = 80 * time.Millisecond
	cache, err := dedup.NewCache(retention, 3)
	if err != nil {
		t.Fatal(err)
	}
	srv, err := New("127.0.0.1:0", h, cache)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- srv.Serve(ctx) }()
	t.Cleanup(func() {
		cancel()
		_ = srv.Close()
		select {
		case serveErr := <-done:
			if serveErr != nil {
				t.Errorf("Serve: %v", serveErr)
			}
		case <-time.After(time.Second):
			t.Error("Serve did not stop")
		}
	})

	conn, err := net.DialUDP("udp", nil, srv.conn.LocalAddr().(*net.UDPAddr))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
	send := func(req protocol.Request) ([]byte, protocol.Response) {
		t.Helper()
		wire, encodeErr := protocol.EncodeRequest(req)
		if encodeErr != nil {
			t.Fatal(encodeErr)
		}
		if _, writeErr := conn.Write(wire); writeErr != nil {
			t.Fatal(writeErr)
		}
		buf := make([]byte, protocol.MaxPacketSize+1)
		n, readErr := conn.Read(buf)
		if readErr != nil {
			t.Fatal(readErr)
		}
		responseWire := bytes.Clone(buf[:n])
		response, decodeErr := protocol.DecodeResponse(responseWire)
		if decodeErr != nil {
			t.Fatalf("DecodeResponse: %v", decodeErr)
		}
		return responseWire, response
	}

	firstReq := protocol.Request{Header: protocol.Header{Op: protocol.OpSet, ClientID: 1, RequestID: 1, Sequence: 1}, Key: []byte("first"), Value: []byte("ok")}
	firstWire, firstResp := send(firstReq)
	if firstResp.Status != protocol.StatusOK {
		t.Fatalf("first SET status=%s, want OK", firstResp.Status)
	}
	// The exact retry must still be served while the cache is full.
	replayWire, replayResp := send(firstReq)
	if replayResp.Status != protocol.StatusOK || !bytes.Equal(firstWire, replayWire) {
		t.Fatalf("completed repeat was not replayed byte-for-byte: status=%s", replayResp.Status)
	}

	secondReq := protocol.Request{Header: protocol.Header{Op: protocol.OpSet, ClientID: 1, RequestID: 2, Sequence: 2}, Key: []byte("second"), Value: []byte("ok")}
	_, secondResp := send(secondReq)
	if secondResp.Status != protocol.StatusOK {
		t.Fatalf("second SET status=%s, want OK", secondResp.Status)
	}
	thirdReq := protocol.Request{Header: protocol.Header{Op: protocol.OpSet, ClientID: 1, RequestID: 3, Sequence: 3}, Key: []byte("third"), Value: []byte("ok")}
	_, thirdResp := send(thirdReq)
	if thirdResp.Status != protocol.StatusOK {
		t.Fatalf("third SET status=%s, want OK", thirdResp.Status)
	}
	busyReq := protocol.Request{Header: protocol.Header{Op: protocol.OpSet, ClientID: 1, RequestID: 4, Sequence: 4}, Key: []byte("rejected"), Value: []byte("must-not-be-written")}
	_, busyResp := send(busyReq)
	if busyResp.Status != protocol.StatusServerBusy || busyResp.Message == "" {
		t.Fatalf("full-cache SET response=%#v, want SERVER_BUSY", busyResp)
	}
	if _, err := store.Get("rejected"); !errors.Is(err, storage.ErrEntryNotFound) {
		t.Fatalf("rejected SET changed Storage: Get error=%v", err)
	}

	// Completed entries expire from Complete; then a fresh request can use the slot.
	time.Sleep(retention + 30*time.Millisecond)
	recoveredReq := protocol.Request{Header: protocol.Header{Op: protocol.OpSet, ClientID: 1, RequestID: 5, Sequence: 5}, Key: []byte("after-retention"), Value: []byte("accepted")}
	_, recoveredResp := send(recoveredReq)
	if recoveredResp.Status != protocol.StatusOK {
		t.Fatalf("SET after retention status=%s, want OK", recoveredResp.Status)
	}

	// An oversized KEYS response must not poison the server's next request.
	for i := 0; i < 8; i++ {
		key := []byte("bulk:" + string(bytes.Repeat([]byte{'x'}, 230)) + string(rune('a'+i)))
		if err := store.Set(string(key), storage.NewStringValue([]byte("v")), 0); err != nil {
			t.Fatal(err)
		}
	}
	keysReq := protocol.Request{Header: protocol.Header{Op: protocol.OpKeys, ClientID: 1, RequestID: 6, Sequence: 6}, Pattern: `^bulk:`}
	_, tooLarge := send(keysReq)
	if tooLarge.Status != protocol.StatusTooLarge {
		t.Fatalf("large KEYS status=%s, want TOO_LARGE", tooLarge.Status)
	}
	pingReq := protocol.Request{Header: protocol.Header{Op: protocol.OpPing, ClientID: 1, RequestID: 7, Sequence: 7}}
	_, pingResp := send(pingReq)
	if pingResp.Status != protocol.StatusOK {
		t.Fatalf("PING after TOO_LARGE status=%s, want OK", pingResp.Status)
	}
}

func TestDedupSaturationP99Loopback(t *testing.T) {
	t.Parallel()
	store := storage.NewMemoryStore(8)
	h, err := handler.New(store)
	if err != nil {
		t.Fatal(err)
	}
	const capacity = 128
	cache, err := dedup.NewCache(time.Minute, capacity)
	if err != nil {
		t.Fatal(err)
	}
	srv, err := New("127.0.0.1:0", h, cache)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- srv.Serve(ctx) }()
	t.Cleanup(func() {
		cancel()
		_ = srv.Close()
		select {
		case serveErr := <-done:
			if serveErr != nil {
				t.Errorf("Serve: %v", serveErr)
			}
		case <-time.After(time.Second):
			t.Error("Serve did not stop")
		}
	})

	conn, err := net.DialUDP("udp", nil, srv.conn.LocalAddr().(*net.UDPAddr))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	var requestID uint64
	send := func() (protocol.Response, time.Duration) {
		t.Helper()
		requestID++
		req := protocol.Request{Header: protocol.Header{Op: protocol.OpPing, ClientID: 700, RequestID: requestID, Sequence: uint32(requestID)}}
		wire, encodeErr := protocol.EncodeRequest(req)
		if encodeErr != nil {
			t.Fatal(encodeErr)
		}
		started := time.Now()
		if _, writeErr := conn.Write(wire); writeErr != nil {
			t.Fatal(writeErr)
		}
		buf := make([]byte, protocol.MaxPacketSize+1)
		n, readErr := conn.Read(buf)
		elapsed := time.Since(started)
		if readErr != nil {
			t.Fatal(readErr)
		}
		resp, decodeErr := protocol.DecodeResponse(buf[:n])
		if decodeErr != nil {
			t.Fatal(decodeErr)
		}
		return resp, elapsed
	}

	// Warm and measure while the cache still has room.
	for i := 0; i < 32; i++ {
		resp, _ := send()
		if resp.Status != protocol.StatusOK {
			t.Fatalf("warmup status=%s, want OK", resp.Status)
		}
	}
	baseline := make([]time.Duration, 32)
	for i := range baseline {
		resp, elapsed := send()
		if resp.Status != protocol.StatusOK {
			t.Fatalf("baseline status=%s, want OK", resp.Status)
		}
		baseline[i] = elapsed
	}
	for cache.Len() < capacity {
		resp, _ := send()
		if resp.Status != protocol.StatusOK {
			t.Fatalf("cache fill status=%s before capacity, want OK", resp.Status)
		}
	}

	saturated := make([]time.Duration, 64)
	for i := range saturated {
		resp, elapsed := send()
		if resp.Status != protocol.StatusServerBusy {
			t.Fatalf("saturated status=%s, want SERVER_BUSY", resp.Status)
		}
		saturated[i] = elapsed
	}
	sortDurations(baseline)
	sortDurations(saturated)
	t.Logf("loopback dedup saturation p99: before_full=%s during_full=%s (samples=%d/%d)",
		percentileDuration(baseline, 99), percentileDuration(saturated, 99), len(baseline), len(saturated))
}

func sortDurations(values []time.Duration) {
	for i := 1; i < len(values); i++ {
		for j := i; j > 0 && values[j] < values[j-1]; j-- {
			values[j], values[j-1] = values[j-1], values[j]
		}
	}
}

func percentileDuration(sorted []time.Duration, percent int) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	index := (len(sorted) - 1) * percent / 100
	return sorted[index]
}
