package client_test

import (
	"errors"
	"io"
	"net"
	"os"
	"strings"
	"testing"
	"time"

	"kvdb/internal/client"
	"kvdb/internal/protocol"
	"kvdb/internal/protocol/pb"
)

const peerWait = 5 * time.Second

func dialFakeTCP(t *testing.T, timeout time.Duration) (*client.Client, *net.TCPListener, *net.TCPConn) {
	t.Helper()
	l, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	c, err := client.New(l.Addr().String(), timeout)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	if err := l.SetDeadline(time.Now().Add(peerWait)); err != nil {
		t.Fatal(err)
	}
	conn, err := l.AcceptTCP()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	if err := conn.SetDeadline(time.Now().Add(peerWait)); err != nil {
		t.Fatal(err)
	}
	return c, l, conn
}

// Start Do asynchronously so the test itself can control the peer in wire order.
func startMutation(c *client.Client) <-chan error {
	done := make(chan error, 1)
	go func() {
		_, err := c.Do(protocol.Packet{Op: protocol.OpSet, Request: &protocol.Request{Key: []byte("mutation"), Value: []byte{0, 255}}})
		done <- err
	}()
	return done
}

func readMutation(t *testing.T, peer *net.TCPConn) *pb.Packet {
	t.Helper()
	data, err := protocol.ReadFrame(peer)
	if err != nil {
		t.Fatal(err)
	}
	p, err := protocol.Decode(data)
	if err != nil {
		t.Fatal(err)
	}
	r := p.GetRequest()
	if p.GetRequestId() != 1 || p.GetOp() != protocol.OpSet.ToPbOperation() || r == nil || string(r.GetKey()) != "mutation" || string(r.GetValue()) != string([]byte{0, 255}) {
		t.Fatalf("unexpected request %v", p)
	}
	return p
}

func waitDo(t *testing.T, done <-chan error) error {
	t.Helper()
	select {
	case err := <-done:
		return err
	case <-time.After(peerWait):
		t.Fatal("Do did not return")
		return nil
	}
}

func assertClientClosed(t *testing.T, c *client.Client, peer *net.TCPConn) {
	t.Helper()
	if _, err := c.Do(protocol.Packet{Op: protocol.OpPing, Request: &protocol.Request{}}); !errors.Is(err, net.ErrClosed) {
		t.Errorf("next Do = %v, want net.ErrClosed", err)
	}
	var unused [1]byte
	n, err := peer.Read(unused[:])
	if n != 0 || !errors.Is(err, io.EOF) {
		t.Errorf("peer after failed Do read %d bytes, %v; want EOF", n, err)
	}
}

func TestTCPClientRejectsBadReplies(t *testing.T) {
	for _, tc := range []struct {
		name       string
		wire       []byte
		change     func(*pb.Packet)
		closeWrite bool
		want       error
		contains   string
	}{
		{name: "wrong ID", change: func(p *pb.Packet) { p.RequestId++ }, want: protocol.ErrBadRequest, contains: "does not match"},
		{name: "wrong operation", change: func(p *pb.Packet) { p.Op = protocol.OpPing.ToPbOperation() }, want: protocol.ErrBadRequest, contains: "does not match"},
		{name: "malformed protobuf", wire: []byte{0, 0, 0, 1, 0x80}, contains: "decode response"},
		{name: "truncated header", wire: []byte{0, 0}, closeWrite: true, want: io.ErrUnexpectedEOF},
		{name: "truncated payload", wire: []byte{0, 0, 0, 2, 1}, closeWrite: true, want: io.ErrUnexpectedEOF},
		{name: "missing payload after complete header", wire: []byte{0, 0, 0, 2}, closeWrite: true, want: io.ErrUnexpectedEOF},
		{name: "oversized response", wire: []byte{0, 64, 0, 1}, want: protocol.ErrTooLarge},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, _, peer := dialFakeTCP(t, peerWait)
			done := startMutation(c)
			req := readMutation(t, peer)
			if tc.wire != nil {
				if n, err := peer.Write(tc.wire); err != nil || n != len(tc.wire) {
					t.Fatalf("reply write = %d, %v", n, err)
				}
			} else {
				reply := &pb.Packet{Op: req.GetOp(), RequestId: req.GetRequestId(), Body: &pb.Packet_Response{Response: &pb.Response{Status: protocol.StatusOK.ToPbStatus()}}}
				tc.change(reply)
				data, err := protocol.Encode(reply)
				if err != nil {
					t.Fatal(err)
				}
				if err := protocol.WriteFrame(peer, data); err != nil {
					t.Fatal(err)
				}
			}
			if tc.closeWrite {
				if err := peer.CloseWrite(); err != nil {
					t.Fatal(err)
				}
			}
			err := waitDo(t, done)
			if err == nil || tc.want != nil && !errors.Is(err, tc.want) || tc.contains != "" && !strings.Contains(err.Error(), tc.contains) {
				t.Errorf("Do error = %v, want %v containing %q", err, tc.want, tc.contains)
			}
			assertClientClosed(t, c, peer)
		})
	}
}

func TestTCPClientTimeoutAndConcurrentClose(t *testing.T) {
	t.Run("response timeout", func(t *testing.T) {
		c, _, peer := dialFakeTCP(t, 500*time.Millisecond)
		done := startMutation(c)
		readMutation(t, peer)
		if err := waitDo(t, done); !errors.Is(err, client.ErrRequestTimeout) {
			t.Errorf("Do = %v, want response timeout", err)
		}
		assertClientClosed(t, c, peer)
	})
	t.Run("close while waiting", func(t *testing.T) {
		c, _, peer := dialFakeTCP(t, peerWait)
		done := startMutation(c)
		readMutation(t, peer)
		if err := c.Close(); err != nil {
			t.Fatal(err)
		}
		if err := waitDo(t, done); !errors.Is(err, net.ErrClosed) {
			t.Errorf("Do = %v, want closed connection", err)
		}
		assertClientClosed(t, c, peer)
	})
}

func TestTCPClientDoesNotRetryMutationAfterLostReply(t *testing.T) {
	c, l, peer := dialFakeTCP(t, peerWait)
	done := startMutation(c)
	readMutation(t, peer)
	// Losing the write half simulates a peer that received the mutation and lost its reply.
	// The read half stays open so a retry on the same connection would be observable.
	if err := peer.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	if err := waitDo(t, done); !errors.Is(err, io.EOF) {
		t.Errorf("Do = %v, want EOF before reply", err)
	}
	assertClientClosed(t, c, peer)
	if err := l.SetDeadline(time.Now().Add(50 * time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	extra, err := l.AcceptTCP()
	if extra != nil {
		_ = extra.Close()
		t.Fatal("client opened a second connection after losing the reply")
	}
	if !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("accept retry: %v", err)
	}
}
