package integration_test

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	"kvdb/internal/client"
	"kvdb/internal/dedup"
	"kvdb/internal/handler"
	"kvdb/internal/protocol"
	"kvdb/internal/server"
	"kvdb/internal/storage"
)

func startKVDBForTest(t *testing.T) (string, *storage.MemoryStore) {
	t.Helper()
	probe, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.ParseIP("127.0.0.1"), Port: 0})
	if err != nil {
		t.Fatal(err)
	}
	addr := probe.LocalAddr().String()
	if err := probe.Close(); err != nil {
		t.Fatal(err)
	}

	store := storage.NewMemoryStore(8)
	h, err := handler.New(store)
	if err != nil {
		t.Fatal(err)
	}
	cache, err := dedup.NewCache(time.Minute, 1024)
	if err != nil {
		t.Fatalf("dedup.NewCache: %v", err)
	}
	srv, err := server.New(addr, h, cache)
	if err != nil {
		t.Fatalf("server.New: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- srv.Serve(ctx) }()
	t.Cleanup(func() {
		cancel()
		_ = srv.Close()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("Serve returned error: %v", err)
			}
		case <-time.After(time.Second):
			t.Error("Serve did not stop")
		}
	})
	return addr, store
}

func doKVDB(t *testing.T, c *client.Client, req protocol.Request) protocol.Response {
	t.Helper()
	resp, err := c.Do(req)
	if err != nil {
		t.Fatalf("Client.Do(%s): %v", req.Header.Op, err)
	}
	return resp
}

func TestRealUDPCommandsAndOversizedDatagramRecovery(t *testing.T) {
	addr, store := startKVDBForTest(t)
	c, err := client.New(addr, time.Second)
	if err != nil {
		t.Fatalf("client.New: %v", err)
	}
	defer func() { _ = c.Close() }()

	if got := doKVDB(t, c, protocol.Request{Header: protocol.Header{Op: protocol.OpPing}}).Status; got != protocol.StatusOK {
		t.Fatalf("PING status = %s, want OK", got)
	}

	binaryValue := []byte{0x00, 0xff, 0x41, 0x00, 0x80}
	set := doKVDB(t, c, protocol.Request{Header: protocol.Header{Op: protocol.OpSet}, Key: []byte("binary"), Value: binaryValue})
	if set.Status != protocol.StatusOK {
		t.Fatalf("SET status = %s, want OK", set.Status)
	}
	get := doKVDB(t, c, protocol.Request{Header: protocol.Header{Op: protocol.OpGet}, Key: []byte("binary")})
	if get.Status != protocol.StatusOK || string(get.Value) != string(binaryValue) {
		t.Fatalf("GET = %#v, want binary value %x", get, binaryValue)
	}

	firstNX := doKVDB(t, c, protocol.Request{Header: protocol.Header{Op: protocol.OpSetNX}, Key: []byte("nx"), Value: []byte("winner")})
	secondNX := doKVDB(t, c, protocol.Request{Header: protocol.Header{Op: protocol.OpSetNX}, Key: []byte("nx"), Value: []byte("loser")})
	if firstNX.Status != protocol.StatusOK || secondNX.Status != protocol.StatusNotSet {
		t.Fatalf("SETNX statuses = %s, %s; want OK, NOT_SET", firstNX.Status, secondNX.Status)
	}
	storedNX := doKVDB(t, c, protocol.Request{Header: protocol.Header{Op: protocol.OpGet}, Key: []byte("nx")})
	if string(storedNX.Value) != "winner" {
		t.Fatalf("SETNX overwrote winner: %q", storedNX.Value)
	}

	for i, want := range []uint64{1, 0} {
		resp := doKVDB(t, c, protocol.Request{Header: protocol.Header{Op: protocol.OpDel}, Key: []byte("nx")})
		if resp.Status != protocol.StatusOK || resp.Deleted != want {
			t.Fatalf("DEL #%d = %#v, want deleted=%d", i+1, resp, want)
		}
	}

	if err := store.Set("permanent", storage.NewStringValue([]byte("v")), 0); err != nil {
		t.Fatal(err)
	}
	ttl := doKVDB(t, c, protocol.Request{Header: protocol.Header{Op: protocol.OpTTL}, Key: []byte("permanent")})
	if ttl.Status != protocol.StatusOK || ttl.TTLMs != -1 {
		t.Fatalf("TTL without expiration = %#v, want OK/-1", ttl)
	}
	if expire := doKVDB(t, c, protocol.Request{Header: protocol.Header{Op: protocol.OpExpire}, Key: []byte("permanent"), TTLMs: 20}); expire.Status != protocol.StatusOK {
		t.Fatalf("EXPIRE = %#v, want OK", expire)
	}
	time.Sleep(35 * time.Millisecond)
	expired := doKVDB(t, c, protocol.Request{Header: protocol.Header{Op: protocol.OpGet}, Key: []byte("permanent")})
	if expired.Status != protocol.StatusNotFound || expired.Message != "" {
		t.Fatalf("GET expired key = %#v, want NOT_FOUND with empty Message", expired)
	}

	for _, key := range []string{"keys:z", "keys:a", "keys:m"} {
		if err := store.Set(key, storage.NewStringValue([]byte("v")), 0); err != nil {
			t.Fatal(err)
		}
	}
	keys := doKVDB(t, c, protocol.Request{Header: protocol.Header{Op: protocol.OpKeys}, Pattern: `^keys:`})
	if keys.Status != protocol.StatusOK || strings.Join(keys.Keys, ",") != "keys:a,keys:m,keys:z" {
		t.Fatalf("KEYS = %#v, want lexicographically sorted keys", keys)
	}
	empty := doKVDB(t, c, protocol.Request{Header: protocol.Header{Op: protocol.OpKeys}, Pattern: `^does-not-exist:`})
	if empty.Status != protocol.StatusOK || len(empty.Keys) != 0 {
		t.Fatalf("empty KEYS result = %#v, want OK and no keys", empty)
	}

	for i := 0; i < 8; i++ {
		key := fmt.Sprintf("large:%s:%d", strings.Repeat("x", 235), i)
		if err := store.Set(key, storage.NewStringValue([]byte("v")), 0); err != nil {
			t.Fatal(err)
		}
	}
	tooLarge := doKVDB(t, c, protocol.Request{Header: protocol.Header{Op: protocol.OpKeys}, Pattern: `^large:`})
	if tooLarge.Status != protocol.StatusTooLarge || tooLarge.Message == "" {
		t.Fatalf("large KEYS result = %#v, want TOO_LARGE", tooLarge)
	}

	// A raw datagram over the protocol limit must be discarded without
	// preventing the same server from processing a following valid request.
	raw, err := net.Dial("udp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	if err := raw.SetDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := raw.Write(make([]byte, protocol.MaxPacketSize+1)); err != nil {
		t.Fatalf("write oversized datagram: %v", err)
	}
	pingPacket, err := protocol.EncodeRequest(protocol.Request{
		Header: protocol.Header{Op: protocol.OpPing, ClientID: 9001, RequestID: 9002, Sequence: 9003},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := raw.Write(pingPacket); err != nil {
		t.Fatalf("write PING after oversized datagram: %v", err)
	}
	buf := make([]byte, protocol.MaxPacketSize+1)
	n, err := raw.Read(buf)
	if err != nil {
		t.Fatalf("read PING after oversized datagram: %v", err)
	}
	resp, err := protocol.DecodeResponse(buf[:n])
	if err != nil || resp.Status != protocol.StatusOK || resp.Header.ClientID != 9001 || resp.Header.RequestID != 9002 || resp.Header.Sequence != 9003 {
		t.Fatalf("PING after oversized datagram = %#v, decode error %v", resp, err)
	}
}

func TestLostFirstSetNXResponseReplaysOriginalWireResponse(t *testing.T) {
	serverAddr, store := startKVDBForTest(t)
	backend, err := net.ResolveUDPAddr("udp", serverAddr)
	if err != nil {
		t.Fatal(err)
	}
	proxy, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.ParseIP("127.0.0.1"), Port: 0})
	if err != nil {
		t.Fatal(err)
	}
	defer proxy.Close()
	if err := proxy.SetDeadline(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatal(err)
	}

	type proxyResult struct {
		first  []byte
		second []byte
		err    error
	}
	proxyDone := make(chan proxyResult, 1)
	go func() {
		var result proxyResult
		var clientAddr *net.UDPAddr
		for attempt := 0; attempt < 2; attempt++ {
			buf := make([]byte, protocol.MaxPacketSize+1)
			n, addr, readErr := proxy.ReadFromUDP(buf)
			if readErr != nil {
				result.err = readErr
				proxyDone <- result
				return
			}
			if clientAddr == nil {
				clientAddr = addr
			} else if addr.String() != clientAddr.String() {
				result.err = fmt.Errorf("retry came from a different client socket")
				proxyDone <- result
				return
			}
			requestBytes := append([]byte(nil), buf[:n]...)
			backendConn, dialErr := net.DialUDP("udp", nil, backend)
			if dialErr != nil {
				result.err = dialErr
				proxyDone <- result
				return
			}
			_ = backendConn.SetDeadline(time.Now().Add(time.Second))
			if _, writeErr := backendConn.Write(requestBytes); writeErr != nil {
				_ = backendConn.Close()
				result.err = writeErr
				proxyDone <- result
				return
			}
			response := make([]byte, protocol.MaxPacketSize+1)
			responseN, readErr := backendConn.Read(response)
			_ = backendConn.Close()
			if readErr != nil {
				result.err = readErr
				proxyDone <- result
				return
			}
			responseBytes := append([]byte(nil), response[:responseN]...)
			if attempt == 0 {
				// Simulate the network dropping the first final server response.
				result.first = responseBytes
				continue
			}
			result.second = responseBytes
			if _, writeErr := proxy.WriteToUDP(responseBytes, clientAddr); writeErr != nil {
				result.err = writeErr
				proxyDone <- result
				return
			}
		}
		proxyDone <- result
	}()

	c, err := client.New(proxy.LocalAddr().String(), time.Second)
	if err != nil {
		t.Fatalf("client.New via proxy: %v", err)
	}
	defer c.Close()
	resp, err := c.Do(protocol.Request{
		Header: protocol.Header{Op: protocol.OpSetNX},
		Key:    []byte("retry-once"),
		Value:  []byte("original-winner"),
	})
	if err != nil || resp.Status != protocol.StatusOK {
		t.Fatalf("SETNX after lost response = (%#v, %v), want original OK", resp, err)
	}
	result := <-proxyDone
	if result.err != nil {
		t.Fatal(result.err)
	}
	if len(result.first) == 0 || !bytes.Equal(result.first, result.second) {
		t.Fatalf("cached retry response differs: first=%x second=%x", result.first, result.second)
	}
	decoded, err := protocol.DecodeResponse(result.second)
	if err != nil || decoded.Status != protocol.StatusOK || decoded.Header != resp.Header {
		t.Fatalf("replayed wire response = %#v, decode error = %v", decoded, err)
	}
	stored, err := store.Get("retry-once")
	if err != nil || string(stored.Data) != "original-winner" {
		t.Fatalf("SETNX was not executed exactly once: stored=%q err=%v", stored.Data, err)
	}
}
