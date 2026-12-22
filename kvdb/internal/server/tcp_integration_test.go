package server

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"syscall"
	"testing"
	"time"

	"kvdb/internal/client"
	"kvdb/internal/handler"
	"kvdb/internal/protocol"
	"kvdb/internal/protocol/pb"
	"kvdb/internal/storage"

	"google.golang.org/protobuf/encoding/protowire"
)

const networkWait = 5 * time.Second

func startTCP(t *testing.T, h Handler, cfg Config) (*Server, string, context.CancelFunc, <-chan error) {
	t.Helper()
	s, err := NewWithConfig("127.0.0.1:0", h, cfg)
	if err != nil {
		t.Fatal(err)
	}
	addr := s.listener.Addr().String()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- s.Serve(ctx); close(done) }()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil && !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("Serve: %v", err)
			}
		case <-time.After(shutdownTimeout + networkWait):
			t.Error("Serve did not stop")
		}
	})
	return s, addr, cancel, done
}

func startStoreTCP(t *testing.T, store handler.Store) string {
	t.Helper()
	h, err := handler.New(store)
	if err != nil {
		t.Fatal(err)
	}
	_, addr, _, _ := startTCP(t, h, Config{MaxConnections: DefaultMaxConnections, IdleTimeout: DefaultIdleTimeout})
	return addr
}

func dialKV(t *testing.T, addr string) *client.Client {
	t.Helper()
	c, err := client.New(addr, networkWait)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func doKV(t *testing.T, c *client.Client, op protocol.OpCode, req protocol.Request, want protocol.Status) protocol.Response {
	t.Helper()
	r, err := c.Do(protocol.Packet{Op: op, Request: &req})
	if err != nil || r.Status != want {
		t.Fatalf("%s: response %+v, error %v, want %s", op, r, err, want)
	}
	return r
}

func dialWire(t *testing.T, addr string) *net.TCPConn {
	t.Helper()
	c, err := net.DialTimeout("tcp", addr, networkWait)
	if err != nil {
		t.Fatal(err)
	}
	tcp := c.(*net.TCPConn)
	t.Cleanup(func() { _ = tcp.Close() })
	if err := tcp.SetDeadline(time.Now().Add(networkWait)); err != nil {
		t.Fatal(err)
	}
	return tcp
}

func requestWire(t *testing.T, id uint64, op pb.Operation, req *pb.Request) []byte {
	t.Helper()
	data, err := protocol.Encode(&pb.Packet{RequestId: id, Op: op, Body: &pb.Packet_Request{Request: req}})
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func writeWire(t *testing.T, w io.Writer, p []byte) {
	t.Helper()
	if n, err := w.Write(p); err != nil || n != len(p) {
		t.Fatalf("write %d of %d: %v", n, len(p), err)
	}
}

func expectWire(t *testing.T, r io.Reader, id uint64, op pb.Operation, status protocol.Status) *pb.Response {
	t.Helper()
	data, err := protocol.ReadFrame(r)
	if err != nil {
		t.Fatal(err)
	}
	packet, err := protocol.Decode(data)
	if err != nil {
		t.Fatal(err)
	}
	response := packet.GetResponse()
	if packet.GetRequestId() != id || packet.GetOp() != op || response == nil || response.GetStatus() != status.ToPbStatus() {
		t.Fatalf("reply %v, want id=%d op=%v status=%v", packet, id, op, status)
	}
	return response
}

func expectTCPClosed(t *testing.T, c net.Conn) {
	t.Helper()
	var b [1]byte
	n, err := c.Read(b[:])
	if n != 0 || !peerClosed(err) {
		t.Fatalf("peer did not close without sending data: bytes=%d error=%v", n, err)
	}
}

func TestTCPFramingAndRecovery(t *testing.T) {
	addr := startStoreTCP(t, storage.NewMemoryStore(64))
	ping := protocol.OpPing.ToPbOperation()
	t.Run("fragmented and coalesced then half close", func(t *testing.T) {
		c := dialWire(t, addr)
		first := requestWire(t, 121, ping, &pb.Request{})
		var head [4]byte
		binary.BigEndian.PutUint32(head[:], uint32(len(first)))
		for _, part := range [][]byte{head[:1], head[1:], first[:1], first[1:]} {
			writeWire(t, c, part)
		}
		var frames bytes.Buffer
		for _, id := range []uint64{3, 901} {
			if err := protocol.WriteFrame(&frames, requestWire(t, id, ping, &pb.Request{})); err != nil {
				t.Fatal(err)
			}
		}
		writeWire(t, c, frames.Bytes())
		if err := c.CloseWrite(); err != nil {
			t.Fatal(err)
		}
		for _, id := range []uint64{121, 3, 901} {
			expectWire(t, c, id, ping, protocol.StatusOK)
		}
		expectTCPClosed(t, c)
	})
	t.Run("recoverable protocol errors", func(t *testing.T) {
		c := dialWire(t, addr)
		if err := protocol.WriteFrame(c, []byte{0x80}); err != nil {
			t.Fatal(err)
		}
		for _, tc := range []struct {
			id     uint64
			op     pb.Operation
			status protocol.Status
		}{
			{4, pb.Operation(900), protocol.StatusUnknownOpCode},
			{5, protocol.OpGet.ToPbOperation(), protocol.StatusInvalidArgument},
			{6, ping, protocol.StatusOK},
		} {
			if err := protocol.WriteFrame(c, requestWire(t, tc.id, tc.op, &pb.Request{})); err != nil {
				t.Fatal(err)
			}
			expectWire(t, c, tc.id, tc.op, tc.status)
		}
	})
	for _, tc := range []struct {
		name string
		wire []byte
	}{
		{"zero length", []byte{0, 0, 0, 0}},
		{"oversized length", []byte{0, 64, 0, 1}},
		{"partial header", []byte{0, 0}},
		{"partial payload", []byte{0, 0, 0, 2, 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := dialWire(t, addr)
			writeWire(t, c, tc.wire)
			if err := c.CloseWrite(); err != nil {
				t.Fatal(err)
			}
			expectTCPClosed(t, c)
			doKV(t, dialKV(t, addr), protocol.OpPing, protocol.Request{}, protocol.StatusOK)
		})
	}
	t.Run("exact maximum input", func(t *testing.T) {
		c := dialWire(t, addr)
		data := requestWire(t, 123, ping, &pb.Request{})
		data = protowire.AppendTag(data, 100, protowire.BytesType)
		// The byte-string length occupies four varint bytes at this size.
		data = protowire.AppendBytes(data, make([]byte, 4<<20-len(data)-4))
		if len(data) != 4<<20 {
			t.Fatalf("bad test payload size %d", len(data))
		}
		if err := protocol.WriteFrame(c, data); err != nil {
			t.Fatal(err)
		}
		expectWire(t, c, 123, ping, protocol.StatusOK)
	})
}

func TestTCPLargeKeysResponse(t *testing.T) {
	store := storage.NewMemoryStore(64)
	addr := startStoreTCP(t, store)
	// Each KEYS entry contributes 259 bytes. Keep the successful reply just below 4 MiB.
	const count = 16190
	for i := range count + 10 {
		key := make([]byte, 256)
		key[0] = 'a'
		if i >= count {
			key[0] = 'b'
		}
		for j := range 4 {
			key[j+1] = 'A' + byte(i>>(4*j)&15)
		}
		if err := store.Set(string(key), storage.NewStringValue(nil), 0); err != nil {
			t.Fatal(err)
		}
	}
	c := dialKV(t, addr)
	response := doKV(t, c, protocol.OpKeys, protocol.Request{Pattern: "^a"}, protocol.StatusOK)
	if len(response.Keys) != count || len(response.Keys[0]) != 256 || len(response.Keys[count-1]) != 256 {
		t.Fatalf("large KEYS returned %d keys", len(response.Keys))
	}
	raw := dialWire(t, addr)
	if err := protocol.WriteFrame(raw, requestWire(t, 1, protocol.OpKeys.ToPbOperation(), &pb.Request{})); err != nil {
		t.Fatal(err)
	}
	expectTCPClosed(t, raw)
	doKV(t, c, protocol.OpPing, protocol.Request{}, protocol.StatusOK)
}

func sendRequest(t *testing.T, w io.Writer, id uint64, op pb.Operation, req *pb.Request) {
	t.Helper()
	if err := protocol.WriteFrame(w, requestWire(t, id, op, req)); err != nil {
		t.Fatal(err)
	}
}

func peerClosed(err error) bool {
	return errors.Is(err, io.EOF) || errors.Is(err, syscall.ECONNRESET) || errors.Is(err, syscall.EPIPE)
}
