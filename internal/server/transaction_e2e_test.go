package server

import (
	"bytes"
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"kvdb/internal/client"
	"kvdb/internal/dedup"
	"kvdb/internal/handler"
	"kvdb/internal/protocol"
	"kvdb/internal/protocol/pb"
	"kvdb/internal/storage"

	"google.golang.org/protobuf/proto"
)

func newTransactionServer(t *testing.T, store *storage.MemoryStore) *Server {
	t.Helper()
	h, err := handler.New(store)
	if err != nil {
		t.Fatal(err)
	}
	cache, err := dedup.NewCache(time.Minute, 128)
	if err != nil {
		t.Fatal(err)
	}
	s, err := New("127.0.0.1:0", h, cache)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestTXUDPClientServerStorageEndToEnd(t *testing.T) {
	store := storage.NewMemoryStore()
	for _, key := range []string{"old:1", "old:2"} {
		if err := store.Set(key, storage.NewStringValue([]byte("old")), 0); err != nil {
			t.Fatal(err)
		}
	}
	s := newTransactionServer(t, store)
	ctx, cancel := context.WithCancel(context.Background())
	serveDone := make(chan error, 1)
	go func() { serveDone <- s.Serve(ctx) }()
	t.Cleanup(func() {
		cancel()
		_ = s.Close()
		if err := <-serveDone; err != nil {
			t.Errorf("Serve: %v", err)
		}
	})

	c, err := client.New(s.conn.LocalAddr().String(), 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	resp, err := c.Do(protocol.Request{
		Header: protocol.Header{Op: protocol.OpTx},
		BatchItems: []protocol.BatchItem{
			{Op: protocol.OpDel, Key: []byte("old:1")},
			{Op: protocol.OpDel, Key: []byte("old:2")},
			{Op: protocol.OpSet, Key: []byte("new:1"), Value: []byte("one")},
			{Op: protocol.OpSet, Key: []byte("new:2"), Value: []byte("two")},
			{Op: protocol.OpGet, Key: []byte("new:1")},
			{Op: protocol.OpTTL, Key: []byte("new:2")},
			{Op: protocol.OpSetNX, Key: []byte("new:1"), Value: []byte("must-not-replace")},
			{Op: protocol.OpDel, Key: []byte("missing")},
			{Op: protocol.OpExpire, Key: []byte("new:1"), TTLMs: 5000},
			{Op: protocol.OpTTL, Key: []byte("new:1")},
		},
	})
	if err != nil {
		t.Fatalf("Client.Do TX: %v", err)
	}
	if resp.Status != protocol.StatusOK || len(resp.BatchResults) != 10 {
		t.Fatalf("TX response = %#v", resp)
	}
	wantStatus := []protocol.Status{
		protocol.StatusOK, protocol.StatusOK, protocol.StatusOK, protocol.StatusOK,
		protocol.StatusOK, protocol.StatusOK, protocol.StatusNotSet, protocol.StatusOK,
		protocol.StatusOK, protocol.StatusOK,
	}
	for i, want := range wantStatus {
		if got := resp.BatchResults[i].Status; got != want {
			t.Errorf("result[%d] status = %s, want %s", i, got, want)
		}
		if got := resp.BatchResults[i].Op; got != []protocol.OpCode{
			protocol.OpDel, protocol.OpDel, protocol.OpSet, protocol.OpSet, protocol.OpGet,
			protocol.OpTTL, protocol.OpSetNX, protocol.OpDel, protocol.OpExpire, protocol.OpTTL,
		}[i] {
			t.Errorf("result[%d] op = %s, want operation at request position", i, got)
		}
	}
	if resp.BatchResults[0].Deleted != 1 || resp.BatchResults[1].Deleted != 1 || resp.BatchResults[7].Deleted != 0 {
		t.Errorf("DEL results = %#v / %#v / %#v", resp.BatchResults[0], resp.BatchResults[1], resp.BatchResults[7])
	}
	if string(resp.BatchResults[4].Value) != "one" || resp.BatchResults[5].TTLMs != -1 || resp.BatchResults[9].TTLMs <= 0 {
		t.Errorf("GET/TTL results = %#v / %#v / %#v", resp.BatchResults[4], resp.BatchResults[5], resp.BatchResults[9])
	}
	for _, key := range []string{"old:1", "old:2"} {
		if _, err := store.Get(key); err != storage.ErrEntryNotFound {
			t.Errorf("old key %q still present or returned wrong error: %v", key, err)
		}
	}
	got, err := store.Get("new:1")
	if err != nil || string(got.Data) != "one" {
		t.Fatalf("new:1 = (%q, %v), want original value", got.Data, err)
	}
}

func TestTXDedupReturnsIdenticalCachedResponseAndRejectsPayloadConflict(t *testing.T) {
	store := storage.NewMemoryStore()
	s := newTransactionServer(t, store)
	t.Cleanup(func() { _ = s.Close() })
	header := protocol.Header{Op: protocol.OpTx, ClientID: 700, RequestID: 800, Sequence: 9}
	request := protocol.Request{Header: header, BatchItems: []protocol.BatchItem{{Op: protocol.OpSet, Key: []byte("dedup-key"), Value: []byte("first")}}}
	wire, err := protocol.EncodeRequest(request)
	if err != nil {
		t.Fatal(err)
	}

	// Treat the first response as lost. Replaying the same bytes must return
	// the exact cached wire response rather than executing the TX again.
	firstResponse, err := s.handlePacket(wire)
	if err != nil {
		t.Fatal(err)
	}
	secondResponse, err := s.handlePacket(wire)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(firstResponse, secondResponse) {
		t.Fatal("identical retry did not return byte-identical cached response")
	}

	conflict, err := protocol.EncodeRequest(protocol.Request{
		Header:     header,
		BatchItems: []protocol.BatchItem{{Op: protocol.OpSet, Key: []byte("dedup-key"), Value: []byte("second")}},
	})
	if err != nil {
		t.Fatal(err)
	}
	conflictResponse, err := s.handlePacket(conflict)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := protocol.DecodeResponse(conflictResponse)
	if err != nil {
		t.Fatal(err)
	}
	if decoded.Status != protocol.StatusRequestConflict {
		t.Fatalf("conflicting payload status = %s, want REQUEST_CONFLICT", decoded.Status)
	}
	got, err := store.Get("dedup-key")
	if err != nil || string(got.Data) != "first" {
		t.Fatalf("conflicting retry changed committed value: (%q, %v)", got.Data, err)
	}
}

func TestTXValidationAndMaximumPotentialResponseRejectBeforeMutation(t *testing.T) {
	store := storage.NewMemoryStore()
	if err := store.Set("existing", storage.NewStringValue([]byte("unchanged")), 0); err != nil {
		t.Fatal(err)
	}
	s := newTransactionServer(t, store)
	ctx, cancel := context.WithCancel(context.Background())
	serveDone := make(chan error, 1)
	go func() { serveDone <- s.Serve(ctx) }()
	t.Cleanup(func() {
		cancel()
		_ = s.Close()
		if err := <-serveDone; err != nil {
			t.Errorf("Serve: %v", err)
		}
	})

	raw, err := net.DialUDP("udp", nil, s.conn.LocalAddr().(*net.UDPAddr))
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	if err := raw.SetDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	sendInvalid := func(packet *pb.Packet, want protocol.Status) {
		t.Helper()
		wire, err := proto.Marshal(packet)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := raw.Write(wire); err != nil {
			t.Fatal(err)
		}
		buf := make([]byte, protocol.MaxPacketSize+1)
		n, err := raw.Read(buf)
		if err != nil {
			t.Fatalf("read validation response: %v", err)
		}
		response, err := protocol.DecodeResponse(buf[:n])
		if err != nil {
			t.Fatalf("DecodeResponse: %v", err)
		}
		if response.Status != want {
			t.Fatalf("validation response status = %s, want %s", response.Status, want)
		}
	}

	// Build protobuf directly because the public request encoder rejects the
	// maximum-potential-response overflow before the packet reaches UDP.
	sendInvalid(&pb.Packet{
		Version: protocol.ProtocolVersion, ClientId: 31, RequestId: 32, Sequence: 33,
		Op: pb.Operation_OPERATION_TX,
		Body: &pb.Packet_Request{Request: &pb.Request{BatchItems: []*pb.BatchItem{
			{Op: pb.Operation_OPERATION_GET, Key: []byte("existing")},
			{Op: pb.Operation_OPERATION_GET, Key: []byte("existing")},
		}}},
	}, protocol.StatusTooLarge)

	// A valid prefix followed by a forbidden operation must fail validation
	// before the Handler/Storage layer sees any item.
	sendInvalid(&pb.Packet{
		Version: protocol.ProtocolVersion, ClientId: 41, RequestId: 42, Sequence: 43,
		Op: pb.Operation_OPERATION_TX,
		Body: &pb.Packet_Request{Request: &pb.Request{BatchItems: []*pb.BatchItem{
			{Op: pb.Operation_OPERATION_SET, Key: []byte("invalid-prefix"), Value: []byte("must-not-commit")},
			{Op: pb.Operation_OPERATION_KEYS, Key: []byte("not-allowed")},
		}}},
	}, protocol.StatusInvalidArgument)

	got, err := store.Get("existing")
	if err != nil || string(got.Data) != "unchanged" {
		t.Fatalf("invalid TX changed existing data: (%q, %v)", got.Data, err)
	}
	if _, err := store.Get("invalid-prefix"); err != storage.ErrEntryNotFound {
		t.Fatalf("invalid TX partially executed SET prefix: %v", err)
	}
}

func TestClientTimeoutDoesNotMeanTXWasNotCommitted(t *testing.T) {
	store := storage.NewMemoryStore()
	s := newTransactionServer(t, store)
	ctx, cancel := context.WithCancel(context.Background())
	serveDone := make(chan error, 1)
	go func() { serveDone <- s.Serve(ctx) }()
	t.Cleanup(func() {
		cancel()
		_ = s.Close()
		if err := <-serveDone; err != nil {
			t.Errorf("Serve: %v", err)
		}
	})

	proxy, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.ParseIP("127.0.0.1"), Port: 0})
	if err != nil {
		t.Fatal(err)
	}
	defer proxy.Close()
	upstream, err := net.DialUDP("udp", nil, s.conn.LocalAddr().(*net.UDPAddr))
	if err != nil {
		t.Fatal(err)
	}
	defer upstream.Close()

	type proxyResult struct {
		packets [][]byte
		err     error
	}
	proxyDone := make(chan proxyResult, 1)
	proxyStop := make(chan struct{})
	go func() {
		result := proxyResult{}
		requestBuffer := make([]byte, protocol.MaxPacketSize+1)
		responseBuffer := make([]byte, protocol.MaxPacketSize+1)
		for {
			select {
			case <-proxyStop:
				proxyDone <- result
				return
			default:
			}
			_ = proxy.SetReadDeadline(time.Now().Add(100 * time.Millisecond))
			n, _, readErr := proxy.ReadFromUDP(requestBuffer)
			if readErr != nil {
				if netErr, ok := readErr.(net.Error); ok && netErr.Timeout() {
					continue
				}
				result.err = readErr
				proxyDone <- result
				return
			}
			packet := bytes.Clone(requestBuffer[:n])
			result.packets = append(result.packets, packet)
			if _, writeErr := upstream.Write(packet); writeErr != nil {
				result.err = writeErr
				proxyDone <- result
				return
			}
			// Consume and deliberately drop the server response. The request has
			// already been executed and cached before the next retry arrives.
			_ = upstream.SetReadDeadline(time.Now().Add(time.Second))
			if _, readErr := upstream.Read(responseBuffer); readErr != nil {
				result.err = readErr
				proxyDone <- result
				return
			}
		}
	}()

	c, err := client.New(proxy.LocalAddr().String(), 450*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	_, doErr := c.Do(protocol.Request{
		Header:     protocol.Header{Op: protocol.OpTx},
		BatchItems: []protocol.BatchItem{{Op: protocol.OpSet, Key: []byte("committed-despite-timeout"), Value: []byte("yes")}},
	})
	if !errors.Is(doErr, client.ErrRequestTimeout) && !errors.Is(doErr, client.ErrRetriesExhausted) {
		t.Fatalf("Do error = %v, want timeout/retry exhaustion after deliberate response loss", doErr)
	}
	close(proxyStop)
	forwarded := <-proxyDone
	if forwarded.err != nil {
		t.Fatalf("UDP proxy: %v", forwarded.err)
	}
	if len(forwarded.packets) == 0 {
		t.Fatal("proxy did not forward any request")
	}
	for i := 1; i < len(forwarded.packets); i++ {
		if !bytes.Equal(forwarded.packets[0], forwarded.packets[i]) {
			t.Fatalf("retry %d was not byte-identical", i+1)
		}
	}
	got, err := store.Get("committed-despite-timeout")
	if err != nil || string(got.Data) != "yes" {
		t.Fatalf("TX did not commit even though all replies were dropped: (%q, %v)", got.Data, err)
	}
}
