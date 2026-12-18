package client

import (
	"net"
	"testing"
	"time"

	"kvdb/internal/protocol"
)

func TestClientTXIgnoresMismatchedResultOrder(t *testing.T) {
	peer, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.ParseIP("127.0.0.1"), Port: 0})
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	if err := peer.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}

	serverErr := make(chan error, 1)
	go func() {
		buf := make([]byte, protocol.MaxPacketSize+1)
		n, addr, readErr := peer.ReadFromUDP(buf)
		if readErr != nil {
			serverErr <- readErr
			return
		}
		req, decodeErr := protocol.DecodeRequest(buf[:n])
		if decodeErr != nil {
			serverErr <- decodeErr
			return
		}
		wrong, encodeErr := protocol.EncodeResponse(protocol.Response{
			Header: req.Header, Status: protocol.StatusOK,
			BatchResults: []protocol.BatchResult{
				{Op: protocol.OpSet, Status: protocol.StatusOK},
				{Op: protocol.OpGet, Status: protocol.StatusOK, Value: []byte("wrong-position")},
			},
		})
		if encodeErr != nil {
			serverErr <- encodeErr
			return
		}
		if _, writeErr := peer.WriteToUDP(wrong, addr); writeErr != nil {
			serverErr <- writeErr
			return
		}
		correct, encodeErr := protocol.EncodeResponse(protocol.Response{
			Header: req.Header, Status: protocol.StatusOK,
			BatchResults: []protocol.BatchResult{
				{Op: protocol.OpGet, Status: protocol.StatusOK, Value: []byte("right-position")},
				{Op: protocol.OpSet, Status: protocol.StatusOK},
			},
		})
		if encodeErr != nil {
			serverErr <- encodeErr
			return
		}
		_, writeErr := peer.WriteToUDP(correct, addr)
		serverErr <- writeErr
	}()

	c, err := New(peer.LocalAddr().String(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	resp, err := c.Do(protocol.Request{
		Header: protocol.Header{Op: protocol.OpTx},
		BatchItems: []protocol.BatchItem{
			{Op: protocol.OpGet, Key: []byte("k")},
			{Op: protocol.OpSet, Key: []byte("k"), Value: []byte("v")},
		},
	})
	if err != nil {
		t.Fatalf("Do: %v", err)
	}
	if len(resp.BatchResults) != 2 || string(resp.BatchResults[0].Value) != "right-position" {
		t.Fatalf("Do accepted mismatched TX result list: %#v", resp.BatchResults)
	}
	if err := <-serverErr; err != nil {
		t.Fatal(err)
	}
}
