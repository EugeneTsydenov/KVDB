package client_test

import (
	"bytes"
	"errors"
	"fmt"
	"net"
	"testing"
	"time"

	"kvdb/internal/client"
	"kvdb/internal/protocol"
)

func newUDPTestPeer(t *testing.T) *net.UDPConn {
	t.Helper()
	peer, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.ParseIP("127.0.0.1"), Port: 0})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = peer.Close() })
	return peer
}

func readUDPDatagram(peer *net.UDPConn) ([]byte, *net.UDPAddr, error) {
	buf := make([]byte, protocol.MaxPacketSize+1)
	n, addr, err := peer.ReadFromUDP(buf)
	if err != nil {
		return nil, nil, err
	}
	return bytes.Clone(buf[:n]), addr, nil
}

func readUDPRequest(t *testing.T, peer *net.UDPConn) ([]byte, protocol.Request, *net.UDPAddr) {
	t.Helper()
	wire, addr, err := readUDPDatagram(peer)
	if err != nil {
		t.Fatalf("ReadFromUDP: %v", err)
	}
	req, err := protocol.DecodeRequest(wire)
	if err != nil {
		t.Fatalf("DecodeRequest: %v", err)
	}
	return wire, req, addr
}

func TestRetrySendsByteIdenticalDatagrams(t *testing.T) {
	t.Parallel()
	peer := newUDPTestPeer(t)
	_ = peer.SetReadDeadline(time.Now().Add(2 * time.Second))
	peerResult := make(chan error, 1)
	go func() {
		first, addr, err := readUDPDatagram(peer)
		if err != nil {
			peerResult <- err
			return
		}
		second, _, err := readUDPDatagram(peer)
		if err != nil {
			peerResult <- err
			return
		}
		if !bytes.Equal(first, second) {
			peerResult <- errors.New("retry datagram differs from first attempt")
			return
		}
		req, err := protocol.DecodeRequest(second)
		if err == nil {
			var response []byte
			response, err = protocol.EncodeResponse(protocol.Response{Header: req.Header, Status: protocol.StatusOK, Value: []byte("ok")})
			if err == nil {
				_, err = peer.WriteToUDP(response, addr)
			}
		}
		peerResult <- err
	}()

	c, err := client.New(peer.LocalAddr().String(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	resp, err := c.Do(protocol.Request{Header: protocol.Header{Op: protocol.OpGet}, Key: []byte("k")})
	if err != nil || resp.Status != protocol.StatusOK || string(resp.Value) != "ok" {
		t.Fatalf("Do = (%#v, %v), want OK response", resp, err)
	}
	if err := <-peerResult; err != nil {
		t.Fatal(err)
	}
}

func TestClientIgnoresMalformedAndMismatchedResponses(t *testing.T) {
	t.Parallel()
	peer := newUDPTestPeer(t)
	_ = peer.SetReadDeadline(time.Now().Add(2 * time.Second))
	peerResult := make(chan error, 1)
	go func() {
		_, req, addr := func() ([]byte, protocol.Request, *net.UDPAddr) {
			wire, peerAddr, err := readUDPDatagram(peer)
			if err != nil {
				peerResult <- err
				return nil, protocol.Request{}, nil
			}
			decoded, decodeErr := protocol.DecodeRequest(wire)
			if decodeErr != nil {
				peerResult <- decodeErr
				return nil, protocol.Request{}, nil
			}
			return wire, decoded, peerAddr
		}()
		if addr == nil {
			return
		}
		if _, err := peer.WriteToUDP([]byte{0xff}, addr); err != nil {
			peerResult <- err
			return
		}
		// These are all valid Responses; only their correlation metadata is wrong.
		for _, mutate := range []func(*protocol.Header){
			func(h *protocol.Header) { h.ClientID++ },
			func(h *protocol.Header) { h.RequestID++ },
			func(h *protocol.Header) { h.Sequence++ },
			func(h *protocol.Header) { h.Op = protocol.OpSet },
		} {
			header := req.Header
			mutate(&header)
			wire, err := protocol.EncodeResponse(protocol.Response{Header: header, Status: protocol.StatusOK})
			if err != nil {
				peerResult <- err
				return
			}
			if _, err := peer.WriteToUDP(wire, addr); err != nil {
				peerResult <- err
				return
			}
		}
		wire, err := protocol.EncodeResponse(protocol.Response{Header: req.Header, Status: protocol.StatusOK, Value: []byte("correct")})
		if err == nil {
			_, err = peer.WriteToUDP(wire, addr)
		}
		peerResult <- err
	}()

	c, err := client.New(peer.LocalAddr().String(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	resp, err := c.Do(protocol.Request{Header: protocol.Header{Op: protocol.OpGet}, Key: []byte("k")})
	if err != nil || string(resp.Value) != "correct" {
		t.Fatalf("Do = (%#v, %v), want matching final response", resp, err)
	}
	if err := <-peerResult; err != nil {
		t.Fatal(err)
	}
}

func TestFinalErrorStatusesDoNotTriggerRetry(t *testing.T) {
	for _, tc := range []struct {
		name   string
		op     protocol.OpCode
		status protocol.Status
	}{
		{name: "NOT_FOUND", op: protocol.OpGet, status: protocol.StatusNotFound},
		{name: "SERVER_BUSY", op: protocol.OpSet, status: protocol.StatusServerBusy},
	} {
		t.Run(tc.name, func(t *testing.T) {
			peer := newUDPTestPeer(t)
			_ = peer.SetReadDeadline(time.Now().Add(2 * time.Second))
			peerResult := make(chan error, 1)
			go func() {
				_, req, addr := func() ([]byte, protocol.Request, *net.UDPAddr) {
					wire, peerAddr, err := readUDPDatagram(peer)
					if err != nil {
						peerResult <- err
						return nil, protocol.Request{}, nil
					}
					decoded, err := protocol.DecodeRequest(wire)
					if err != nil {
						peerResult <- err
						return nil, protocol.Request{}, nil
					}
					return wire, decoded, peerAddr
				}()
				if addr == nil {
					return
				}
				response := protocol.Response{Header: req.Header, Status: tc.status}
				if tc.status == protocol.StatusServerBusy {
					response.Message = "busy"
				}
				wire, err := protocol.EncodeResponse(response)
				if err == nil {
					_, err = peer.WriteToUDP(wire, addr)
				}
				peerResult <- err
			}()
			c, err := client.New(peer.LocalAddr().String(), time.Second)
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			resp, err := c.Do(protocol.Request{Header: protocol.Header{Op: tc.op}, Key: []byte("k")})
			if err != nil || resp.Status != tc.status {
				t.Fatalf("Do = (%#v, %v), want final status %s", resp, err, tc.status)
			}
			if err := <-peerResult; err != nil {
				t.Fatal(err)
			}
			_ = peer.SetReadDeadline(time.Now().Add(250 * time.Millisecond))
			if _, _, err := peer.ReadFromUDP(make([]byte, protocol.MaxPacketSize+1)); err == nil {
				t.Fatal("client sent an unexpected retry after a final Response")
			} else if netErr, ok := err.(net.Error); !ok || !netErr.Timeout() {
				t.Fatalf("unexpected peer read error: %v", err)
			}
		})
	}
}

func TestTotalTimeoutShorterThanAttemptUsesOneSend(t *testing.T) {
	t.Parallel()
	peer := newUDPTestPeer(t)
	_ = peer.SetReadDeadline(time.Now().Add(time.Second))
	c, err := client.New(peer.LocalAddr().String(), 120*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	started := time.Now()
	_, err = c.Do(protocol.Request{Header: protocol.Header{Op: protocol.OpPing}})
	elapsed := time.Since(started)
	if !errors.Is(err, client.ErrRequestTimeout) {
		t.Fatalf("Do error = %v, want ErrRequestTimeout", err)
	}
	if elapsed > 400*time.Millisecond {
		t.Fatalf("Do took %v for 120ms TotalTimeout", elapsed)
	}
	if _, _, err := readUDPRequest(t, peer); err != nil {
		t.Fatal(err)
	}
	_ = peer.SetReadDeadline(time.Now().Add(250 * time.Millisecond))
	if _, _, err := peer.ReadFromUDP(make([]byte, protocol.MaxPacketSize+1)); err == nil {
		t.Fatal("client sent more than one attempt for TotalTimeout < AttemptTimeout")
	}
}

func TestSecondAttemptIsBoundedByRemainingTotalDeadline(t *testing.T) {
	t.Parallel()
	peer := newUDPTestPeer(t)
	_ = peer.SetReadDeadline(time.Now().Add(time.Second))
	c, err := client.New(peer.LocalAddr().String(), 300*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	started := time.Now()
	_, doErr := c.Do(protocol.Request{Header: protocol.Header{Op: protocol.OpPing}})
	elapsed := time.Since(started)
	if !errors.Is(doErr, client.ErrRequestTimeout) {
		t.Fatalf("Do error = %v, want ErrRequestTimeout", doErr)
	}
	if elapsed < 250*time.Millisecond || elapsed > 450*time.Millisecond {
		t.Fatalf("Do took %v, want total deadline around 300ms", elapsed)
	}
	if _, _, err := readUDPRequest(t, peer); err != nil {
		t.Fatal(err)
	}
	if _, _, err := readUDPRequest(t, peer); err != nil {
		t.Fatalf("second attempt was not sent: %v", err)
	}
	_ = peer.SetReadDeadline(time.Now().Add(150 * time.Millisecond))
	if _, _, err := peer.ReadFromUDP(make([]byte, protocol.MaxPacketSize+1)); err == nil {
		t.Fatal("unexpected third attempt after TotalTimeout elapsed")
	}
}

func TestThreeAttemptsEndBeforeLongTotalTimeout(t *testing.T) {
	t.Parallel()
	peer := newUDPTestPeer(t)
	_ = peer.SetReadDeadline(time.Now().Add(2 * time.Second))
	c, err := client.New(peer.LocalAddr().String(), 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	type capture struct {
		packets [][]byte
		err     error
		extra   bool
	}
	peerResult := make(chan capture, 1)
	go func() {
		got := capture{}
		for i := 0; i < client.MaxAttempts; i++ {
			wire, _, err := readUDPDatagram(peer)
			if err != nil {
				got.err = err
				peerResult <- got
				return
			}
			got.packets = append(got.packets, wire)
		}
		_ = peer.SetReadDeadline(time.Now().Add(300 * time.Millisecond))
		_, _, err := peer.ReadFromUDP(make([]byte, protocol.MaxPacketSize+1))
		got.extra = err == nil
		if err != nil {
			if netErr, ok := err.(net.Error); !ok || !netErr.Timeout() {
				got.err = err
			}
		}
		peerResult <- got
	}()

	started := time.Now()
	_, doErr := c.Do(protocol.Request{Header: protocol.Header{Op: protocol.OpPing}})
	elapsed := time.Since(started)
	if !errors.Is(doErr, client.ErrRetriesExhausted) {
		t.Fatalf("Do error = %v, want ErrRetriesExhausted", doErr)
	}
	if elapsed < 500*time.Millisecond || elapsed >= time.Second {
		t.Fatalf("three-attempt run took %v, expected about 600ms and well below 2s", elapsed)
	}
	got := <-peerResult
	if got.err != nil {
		t.Fatal(got.err)
	}
	if got.extra || len(got.packets) != client.MaxAttempts {
		t.Fatalf("captured %d attempts, extra=%v; want exactly %d", len(got.packets), got.extra, client.MaxAttempts)
	}
	for i := 1; i < len(got.packets); i++ {
		if !bytes.Equal(got.packets[0], got.packets[i]) {
			t.Fatalf("attempt %d differs from first serialized datagram", i+1)
		}
	}
}

func TestLocallyInvalidRequestIsNotSent(t *testing.T) {
	t.Parallel()
	peer := newUDPTestPeer(t)
	c, err := client.New(peer.LocalAddr().String(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if _, err := c.Do(protocol.Request{Header: protocol.Header{Op: protocol.OpGet}}); err == nil {
		t.Fatal("invalid GET without key unexpectedly succeeded")
	}
	_ = peer.SetReadDeadline(time.Now().Add(150 * time.Millisecond))
	if _, _, err := peer.ReadFromUDP(make([]byte, protocol.MaxPacketSize+1)); err == nil {
		t.Fatal("invalid request was sent over UDP")
	}
}

func TestCloseUnblocksPendingDo(t *testing.T) {
	t.Parallel()
	peer := newUDPTestPeer(t)
	_ = peer.SetReadDeadline(time.Now().Add(time.Second))
	c, err := client.New(peer.LocalAddr().String(), 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	doDone := make(chan error, 1)
	go func() {
		_, err := c.Do(protocol.Request{Header: protocol.Header{Op: protocol.OpPing}})
		doDone <- err
	}()
	if _, _, err := readUDPRequest(t, peer); err != nil {
		t.Fatal(err)
	}
	if err := c.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	select {
	case err := <-doDone:
		if !errors.Is(err, net.ErrClosed) {
			t.Fatalf("pending Do error = %v, want closed connection", err)
		}
	case <-time.After(300 * time.Millisecond):
		t.Fatal("Close did not unblock pending Do")
	}
}

func TestLateResponseFromPreviousDoCannotCompleteNextDo(t *testing.T) {
	t.Parallel()
	peer := newUDPTestPeer(t)
	_ = peer.SetReadDeadline(time.Now().Add(2 * time.Second))
	c, err := client.New(peer.LocalAddr().String(), 120*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	oldRequest, clientAddr := receiveRequestWhile(t, peer, func() {
		_, doErr := c.Do(protocol.Request{Header: protocol.Header{Op: protocol.OpPing}})
		if !errors.Is(doErr, client.ErrRequestTimeout) {
			t.Errorf("first Do error=%v, want ErrRequestTimeout", doErr)
		}
	})
	stale, err := protocol.EncodeResponse(protocol.Response{Header: oldRequest.Header, Status: protocol.StatusOK})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := peer.WriteToUDP(stale, clientAddr); err != nil {
		t.Fatal(err)
	}

	peerResult := make(chan error, 1)
	go func() {
		wire, addr, err := readUDPDatagram(peer)
		if err != nil {
			peerResult <- err
			return
		}
		newRequest, err := protocol.DecodeRequest(wire)
		if err != nil {
			peerResult <- err
			return
		}
		if newRequest.Header.RequestID == oldRequest.Header.RequestID || newRequest.Header.Sequence == oldRequest.Header.Sequence {
			peerResult <- fmt.Errorf("new Do reused previous request identifiers")
			return
		}
		sendErr := error(nil)
		var response []byte
		response, sendErr = protocol.EncodeResponse(protocol.Response{Header: newRequest.Header, Status: protocol.StatusOK})
		if sendErr == nil {
			_, sendErr = peer.WriteToUDP(response, addr)
		}
		peerResult <- sendErr
	}()
	resp, err := c.Do(protocol.Request{Header: protocol.Header{Op: protocol.OpPing}})
	if err != nil || resp.Header.RequestID == oldRequest.Header.RequestID {
		t.Fatalf("second Do was completed by a stale response: response=%#v err=%v", resp, err)
	}
	if err := <-peerResult; err != nil {
		t.Fatal(err)
	}
}

func receiveRequestWhile(t *testing.T, peer *net.UDPConn, run func()) (protocol.Request, *net.UDPAddr) {
	t.Helper()
	type result struct {
		request protocol.Request
		addr    *net.UDPAddr
		err     error
	}
	read := make(chan result, 1)
	go func() {
		wire, addr, err := readUDPDatagram(peer)
		if err != nil {
			read <- result{err: err}
			return
		}
		req, err := protocol.DecodeRequest(wire)
		read <- result{request: req, addr: addr, err: err}
	}()
	run()
	got := <-read
	if got.err != nil {
		t.Fatalf("read request: %v", got.err)
	}
	return got.request, got.addr
}
