//go:build nonfunctional && linux

package server

import (
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	"kvdb/internal/client"
	p "kvdb/internal/protocol"
	"kvdb/internal/protocol/pb"
	"kvdb/internal/storage"

	"google.golang.org/protobuf/encoding/protowire"
)

func TestNonfunctionalStress(t *testing.T) {
	const slots = 16
	s, addr, store := createWorkloadServer(t, slots)
	before := sampleResources(t, s, store, true)
	live := dialKV(t, addr)
	doKV(t, live, p.OpSet, p.Request{Key: []byte("sentinel"), Value: []byte("intact")}, p.StatusOK)
	// About 3.9 MiB of KEYS result, with a bounded data set and two non-reading peers.
	for i := range 15000 {
		key := fmt.Sprintf("bulk:%05d%0246d", i, 0)
		if err := store.Set(key, storage.NewStringValue(nil), 0); err != nil {
			t.Fatal(err)
		}
	}
	others := make([]*net.TCPConn, 0, slots-1)
	for i := range slots - 1 {
		c := dialWire(t, addr)
		others = append(others, c)
		if i < 2 {
			if err := c.SetReadBuffer(16 << 10); err != nil {
				t.Fatal(err)
			}
			sendRequest(t, c, 1, p.OpKeys.ToPbOperation(), &pb.Request{Pattern: "^bulk:"})
		} else {
			writeWire(t, c, []byte{0, 0, 1, 0, 0x88})
		}
	}
	waitConnections(t, s, slots)
	saturated := sampleResources(t, s, store, false)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for range 64 {
		wg.Go(func() {
			<-start
			conn, err := net.DialTimeout("tcp", addr, workloadTimeout)
			if err != nil {
				t.Errorf("dial overflow: %v", err)
				return
			}
			defer conn.Close()
			if err := conn.SetReadDeadline(time.Now().Add(workloadTimeout)); err != nil {
				t.Error(err)
				return
			}
			var b [1]byte
			if n, err := conn.Read(b[:]); n != 0 || !peerClosed(err) {
				t.Errorf("over-limit client stayed open: read %d %v", n, err)
			}
		})
	}
	close(start)
	wg.Wait()
	if r := doKV(t, live, p.OpGet, p.Request{Key: []byte("sentinel")}, p.StatusOK); string(r.Value) != "intact" {
		t.Fatalf("sentinel corrupted: %+v", r)
	}
	for _, c := range others {
		_ = c.Close()
	}
	waitConnections(t, s, 1)

	raw := dialWire(t, addr)
	data := requestWire(t, 91, p.OpPing.ToPbOperation(), &pb.Request{})
	data = protowire.AppendTag(data, 100, protowire.BytesType)
	data = protowire.AppendBytes(data, make([]byte, 4<<20-len(data)-4))
	if len(data) != 4<<20 {
		t.Fatalf("fixture length %d", len(data))
	}
	if err := p.WriteFrame(raw, data); err != nil {
		t.Fatal(err)
	}
	expectWire(t, raw, 91, p.OpPing.ToPbOperation(), p.StatusOK)
	writeWire(t, raw, []byte{0, 64, 0, 1})
	expectTCPClosed(t, raw)
	waitConnections(t, s, 1)

	for range 4 {
		runConcurrent(t, slots/2, func(_ int) {
			c, err := client.New(addr, workloadTimeout)
			if err != nil {
				t.Error(err)
				return
			}
			defer c.Close()
			r, err := c.Do(p.Packet{Op: p.OpPing, Request: &p.Request{}})
			if err != nil || r.Status != p.StatusOK {
				t.Errorf("churn ping: %+v, %v", r, err)
			}
		})
		waitConnections(t, s, 1)
	}
	doKV(t, live, p.OpMulti, p.Request{}, p.StatusOK)
	queued := p.Request{Key: []byte("never-applied"), Value: []byte("queued")}
	for range 1024 {
		doKV(t, live, p.OpSet, queued, p.StatusQueued)
	}
	doKV(t, live, p.OpSet, queued, p.StatusTooLarge)
	doKV(t, live, p.OpExec, p.Request{}, p.StatusExecAbort)
	doKV(t, live, p.OpGet, p.Request{Key: queued.Key}, p.StatusNotFound)

	const expires = 2000
	items := make([]p.BatchItem, 500)
	for block := range 4 {
		for i := range items {
			items[i] = p.BatchItem{Op: p.OpSet, Key: []byte(fmt.Sprintf("expire:%04d", block*len(items)+i)), TTLMs: 30}
		}
		got := doKV(t, live, p.OpBatch, p.Request{BatchItems: items}, p.StatusOK)
		for _, item := range got.BatchResults {
			if item.Status != p.StatusOK {
				t.Fatalf("expiry fixture: %+v", item)
			}
		}
	}
	deadline := time.Now().Add(networkWait)
	for {
		r := doKV(t, live, p.OpKeys, p.Request{Pattern: "^expire:"}, p.StatusOK)
		if len(r.Keys) == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d of %d keys failed to expire", len(r.Keys), expires)
		}
		awaitTick(t, 5*time.Millisecond) // Poll expiration; order is established by completed BATCH.
	}
	if r := doKV(t, live, p.OpGet, p.Request{Key: []byte("sentinel")}, p.StatusOK); string(r.Value) != "intact" {
		t.Fatal("server did not preserve data after stress")
	}
	_ = live.Close()
	waitConnections(t, s, 0)
	after := sampleResources(t, s, store, true)
	t.Logf("slots=%d rejected=64 churn=32 mass_expiration=%d before=%+v saturated=%+v after=%+v", slots, expires, before, saturated, after)
	if saturated.connections != slots || after.connections != 0 || after.fds > before.fds+2 || after.goroutines > before.goroutines+2 || after.keys != 15001 {
		t.Fatalf("resources or committed key set did not recover: before=%+v after=%+v", before, after)
	}
}
