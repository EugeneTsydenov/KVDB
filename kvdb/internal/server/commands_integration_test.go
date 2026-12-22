package server

import (
	"bytes"
	"context"
	"errors"
	"reflect"
	"sync"
	"testing"
	"time"

	"kvdb/internal/expiration"
	"kvdb/internal/protocol"
	"kvdb/internal/storage"
)

func TestTCPCommandsAndLazyExpiration(t *testing.T) {
	store := storage.NewMemoryStore(64)
	c := dialKV(t, startStoreTCP(t, store))
	doKV(t, c, protocol.OpPing, protocol.Request{}, protocol.StatusOK)
	key := []byte("app:key")
	req := protocol.Request{Key: key}
	doKV(t, c, protocol.OpGet, req, protocol.StatusNotFound)
	doKV(t, c, protocol.OpSetNX, req, protocol.StatusOK)
	if got := doKV(t, c, protocol.OpGet, req, protocol.StatusOK).Value; len(got) != 0 {
		t.Fatalf("empty value = %x", got)
	}
	binary := []byte{0, 255, 1, 0}
	doKV(t, c, protocol.OpSet, protocol.Request{Key: key, Value: binary}, protocol.StatusOK)
	doKV(t, c, protocol.OpSetNX, protocol.Request{Key: key, Value: []byte("ignored")}, protocol.StatusNotSet)
	value, err := store.Get(string(key))
	if err != nil || !bytes.Equal(value.Data, binary) {
		t.Fatalf("storage %x, %v", value.Data, err)
	}
	if got := doKV(t, c, protocol.OpGet, req, protocol.StatusOK).Value; !bytes.Equal(got, binary) {
		t.Fatalf("GET = %x", got)
	}
	if got := doKV(t, c, protocol.OpTTL, req, protocol.StatusOK).TTLMs; got != -1 {
		t.Fatalf("persistent TTL %d", got)
	}
	doKV(t, c, protocol.OpExpire, protocol.Request{Key: key, TTLMs: 20000}, protocol.StatusOK)
	if got := doKV(t, c, protocol.OpTTL, req, protocol.StatusOK).TTLMs; got <= 0 || got > 20000 {
		t.Fatalf("TTL after EXPIRE %d", got)
	}
	if got := doKV(t, c, protocol.OpKeys, protocol.Request{Pattern: "^app:"}, protocol.StatusOK).Keys; !reflect.DeepEqual(got, [][]byte{key}) {
		t.Fatalf("KEYS = %q", got)
	}
	doKV(t, c, protocol.OpKeys, protocol.Request{Pattern: "["}, protocol.StatusInvalidArgument)
	doKV(t, c, protocol.OpSet, protocol.Request{Value: binary}, protocol.StatusInvalidArgument)
	for _, want := range []uint64{1, 0} {
		if got := doKV(t, c, protocol.OpDel, req, protocol.StatusOK).Deleted; got != want {
			t.Fatalf("DEL = %d, want %d", got, want)
		}
	}
	if _, err := store.Get(string(key)); !errors.Is(err, storage.ErrEntryNotFound) {
		t.Fatalf("stored key after DEL: %v", err)
	}
	doKV(t, c, protocol.OpExpire, protocol.Request{Key: key, TTLMs: 10}, protocol.StatusNotFound)
	doKV(t, c, protocol.OpSet, protocol.Request{Key: key, TTLMs: 15}, protocol.StatusOK)
	awaitTick(t, 20*time.Millisecond)
	doKV(t, c, protocol.OpGet, req, protocol.StatusNotFound)
	doKV(t, c, protocol.OpTTL, req, protocol.StatusNotFound)
}

type observedSweeper struct {
	store   *storage.MemoryStore
	start   func()
	deleted chan int
}

func (s observedSweeper) DeleteExpiredBatch(n int) int {
	s.start()
	removed := s.store.DeleteExpiredBatch(n)
	if removed > 0 {
		select {
		case s.deleted <- removed:
		default:
		}
	}
	return removed
}

func awaitTick(t *testing.T, d time.Duration) {
	t.Helper()
	timer := time.NewTimer(d)
	defer timer.Stop()
	<-timer.C
}

func TestTCPActiveExpirationAndOverwrite(t *testing.T) {
	store := storage.NewMemoryStore(64)
	addr := startStoreTCP(t, store)
	c := dialKV(t, addr)
	doKV(t, c, protocol.OpSet, protocol.Request{Key: []byte("expire"), TTLMs: 10}, protocol.StatusOK)
	doKV(t, c, protocol.OpSet, protocol.Request{Key: []byte("replace"), TTLMs: 10}, protocol.StatusOK)
	entered, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	sweeper := observedSweeper{
		store: store,
		start: sync.OnceFunc(func() {
			close(entered)
			<-release
		}),
		deleted: make(chan int, 2),
	}
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Add(1)
	go expiration.NewWorker(sweeper, 128, 2*time.Millisecond).Start(ctx, &wg)
	t.Cleanup(func() { unblock(); cancel(); wg.Wait() })
	waitSignal(t, entered, "expiration worker did not start a sweep")
	doKV(t, c, protocol.OpSet, protocol.Request{Key: []byte("replace"), Value: []byte("fresh")}, protocol.StatusOK)
	unblock()
	select {
	case deleted := <-sweeper.deleted:
		if deleted != 1 {
			t.Fatalf("worker removed %d keys, want only the expired key", deleted)
		}
	case <-time.After(networkWait):
		t.Fatal("worker never deleted expired entries")
	}
	doKV(t, c, protocol.OpGet, protocol.Request{Key: []byte("expire")}, protocol.StatusNotFound)
	if got := doKV(t, c, protocol.OpKeys, protocol.Request{Pattern: "^(expire|replace)$"}, protocol.StatusOK).Keys; !reflect.DeepEqual(got, [][]byte{[]byte("replace")}) {
		t.Fatalf("KEYS after active cleanup = %q", got)
	}
	if value, err := store.Get("replace"); err != nil || string(value.Data) != "fresh" {
		t.Fatalf("replacement lost: %+v, %v", value, err)
	}
}

type batchGateStore struct {
	*storage.MemoryStore
	entered chan struct{}
	release chan struct{}
}

func (s *batchGateStore) Get(key string) (storage.Value, error) {
	if key == "gate" {
		close(s.entered)
		<-s.release
	}
	return s.MemoryStore.Get(key)
}

func TestTCPBatchOrderValidationAndInterleaving(t *testing.T) {
	store := &batchGateStore{MemoryStore: storage.NewMemoryStore(64), entered: make(chan struct{}), release: make(chan struct{})}
	addr := startStoreTCP(t, store)
	a, b := dialKV(t, addr), dialKV(t, addr)
	release := sync.OnceFunc(func() { close(store.release) })
	t.Cleanup(release)
	items := []protocol.BatchItem{
		{Op: protocol.OpSet, Key: []byte("key"), Value: []byte("batch")},
		{Op: protocol.OpGet, Key: []byte("key")},
		{Op: protocol.OpGet, Key: []byte("gate")},
		{Op: protocol.OpGet, Key: []byte("key")},
		{Op: protocol.OpDel, Key: []byte("key")},
	}
	invalid := append([]protocol.BatchItem(nil), items...)
	invalid[4].Key = nil
	doKV(t, a, protocol.OpBatch, protocol.Request{BatchItems: invalid}, protocol.StatusInvalidArgument)
	if _, err := store.MemoryStore.Get("key"); !errors.Is(err, storage.ErrEntryNotFound) {
		t.Fatalf("invalid BATCH applied SET: %v", err)
	}
	type outcome struct {
		r   protocol.Response
		err error
	}
	done := make(chan outcome, 1)
	go func() {
		r, err := a.Do(protocol.Packet{Op: protocol.OpBatch, Request: &protocol.Request{BatchItems: items}})
		done <- outcome{r, err}
	}()
	select {
	case <-store.entered:
	case <-time.After(networkWait):
		t.Fatal("BATCH did not reach interleaving point")
	}
	doKV(t, b, protocol.OpSet, protocol.Request{Key: []byte("key"), Value: []byte("other")}, protocol.StatusOK)
	release()
	var result outcome
	select {
	case result = <-done:
	case <-time.After(networkWait):
		t.Fatal("BATCH did not complete")
	}
	r := result.r
	if result.err != nil || r.Status != protocol.StatusOK || len(r.BatchResults) != len(items) {
		t.Fatalf("BATCH %+v, %v", r, result.err)
	}
	statuses := []protocol.Status{protocol.StatusOK, protocol.StatusOK, protocol.StatusNotFound, protocol.StatusOK, protocol.StatusOK}
	for i, got := range r.BatchResults {
		if got.Op != items[i].Op || got.Status != statuses[i] {
			t.Fatalf("result %d: %+v", i, got)
		}
	}
	if string(r.BatchResults[1].Value) != "batch" || string(r.BatchResults[3].Value) != "other" || r.BatchResults[4].Deleted != 1 {
		t.Fatalf("unexpected ordered BATCH results: %+v", r.BatchResults)
	}
	if _, err := store.MemoryStore.Get("key"); !errors.Is(err, storage.ErrEntryNotFound) {
		t.Fatalf("BATCH did not delete key: %v", err)
	}
}
