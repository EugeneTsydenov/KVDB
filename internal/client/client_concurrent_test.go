package client_test

import (
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	"kvdb/internal/client"
	"kvdb/internal/protocol"
)

func TestConcurrentDoCallsOnOneClientReceiveTheirOwnResponses(t *testing.T) {
	t.Parallel()
	const requests = 24

	peer, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.ParseIP("127.0.0.1"), Port: 0})
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	if err := peer.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}

	peerDone := make(chan error, 1)
	go func() {
		buf := make([]byte, protocol.MaxPacketSize+1)
		for i := 0; i < requests; i++ {
			n, addr, readErr := peer.ReadFromUDP(buf)
			if readErr != nil {
				peerDone <- fmt.Errorf("peer read #%d: %w", i+1, readErr)
				return
			}
			req, decodeErr := protocol.DecodeRequest(buf[:n])
			if decodeErr != nil {
				peerDone <- fmt.Errorf("decode request #%d: %w", i+1, decodeErr)
				return
			}
			wire, encodeErr := protocol.EncodeResponse(protocol.Response{
				Header: req.Header,
				Status: protocol.StatusOK,
				Value:  append([]byte(nil), req.Key...),
			})
			if encodeErr != nil {
				peerDone <- fmt.Errorf("encode response #%d: %w", i+1, encodeErr)
				return
			}
			if _, writeErr := peer.WriteToUDP(wire, addr); writeErr != nil {
				peerDone <- fmt.Errorf("peer write #%d: %w", i+1, writeErr)
				return
			}
		}
		peerDone <- nil
	}()

	c, err := client.New(peer.LocalAddr().String(), 4*time.Second)
	if err != nil {
		t.Fatalf("client.New: %v", err)
	}
	defer c.Close()

	start := make(chan struct{})
	errs := make(chan error, requests)
	var wg sync.WaitGroup
	for i := 0; i < requests; i++ {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			key := []byte(fmt.Sprintf("request-%02d", i))
			resp, doErr := c.Do(protocol.Request{Header: protocol.Header{Op: protocol.OpGet}, Key: key})
			if doErr != nil {
				errs <- fmt.Errorf("Do(%q): %w", key, doErr)
				return
			}
			if string(resp.Value) != string(key) {
				errs <- fmt.Errorf("Do(%q) received response value %q", key, resp.Value)
			}
			if resp.Header.ClientID == 0 || resp.Header.RequestID == 0 || resp.Header.Sequence == 0 {
				errs <- fmt.Errorf("Do(%q) received invalid response header: %#v", key, resp.Header)
			}
		}()
	}
	close(start)
	wg.Wait()
	close(errs)
	for doErr := range errs {
		t.Error(doErr)
	}
	if err := <-peerDone; err != nil {
		t.Fatal(err)
	}
}
