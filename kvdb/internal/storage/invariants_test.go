package storage

import (
	"bytes"
	"errors"
	"strconv"
	"sync"
	"testing"
	"time"
)

func TestMemoryStoreOwnsValueBytes(t *testing.T) {
	for _, name := range []string{"SET", "SETNX"} {
		t.Run(name, func(t *testing.T) {
			store := NewMemoryStore(4)
			input := []byte{0, 255, 42}
			value := NewStringValue(input)
			if name == "SET" {
				if err := store.Set("key", value, 0); err != nil {
					t.Fatal(err)
				}
			} else if created, err := store.SetNX("key", value, 0); err != nil || !created {
				t.Fatalf("SetNX = %v, %v", created, err)
			}
			input[0] = 1
			got, err := store.Get("key")
			if err != nil || !bytes.Equal(got.Data, []byte{0, 255, 42}) {
				t.Fatalf("Get after modifying input: %x, %v", got.Data, err)
			}
			got.Data[1] = 0
			checkValue(t, store, "key", string([]byte{0, 255, 42}))
		})
	}
}

func TestShardExpirationAtExactDeadline(t *testing.T) {
	s := newShard()
	now := time.Unix(100, 0)
	expiry := now.Add(time.Second)
	v := NewStringValue([]byte("value"))
	if !s.setNX("k", v, time.Second, now) {
		t.Fatal("SETNX did not create an absent key")
	}
	justBefore := expiry.Add(-time.Nanosecond)
	if s.setNX("k", v, 0, justBefore) {
		t.Fatal("SETNX overwrote a live key")
	}
	if ttl, err := s.ttl("k", justBefore); err != nil || ttl != time.Nanosecond {
		t.Fatalf("before expiry TTL = %v, %v", ttl, err)
	}
	if _, err := s.get("k", expiry); !errors.Is(err, ErrEntryNotFound) {
		t.Fatalf("GET at expiry = %v", err)
	}
	if _, err := s.ttl("k", expiry); !errors.Is(err, ErrEntryNotFound) {
		t.Fatalf("TTL at expiry = %v", err)
	}
	if !s.setNX("k", v, time.Second, expiry) {
		t.Fatal("SETNX did not replace an expired key")
	}
	if err := s.expire("k", 2*time.Second, expiry); err != nil {
		t.Fatal(err)
	}
	if ttl, err := s.ttl("k", expiry.Add(time.Second)); err != nil || ttl != time.Second {
		t.Fatalf("TTL after renewal = %v, %v", ttl, err)
	}
	s.set("k", v, 0, expiry)
	if _, err := s.ttl("k", expiry.Add(3*time.Second)); !errors.Is(err, ErrKeyNoTTL) {
		t.Fatalf("TTL after overwrite = %v", err)
	}
}

func TestSweepPreservesConcurrentOverwrite(t *testing.T) {
	s := newShard()
	now := time.Unix(100, 0)
	s.set("k", NewStringValue([]byte("old")), time.Second, now)
	start := make(chan struct{})
	var workers sync.WaitGroup
	workers.Go(func() { <-start; s.DeleteExpiredBatch(1, now.Add(time.Second)) })
	workers.Go(func() {
		<-start
		if err := s.Set("k", NewStringValue([]byte("new")), 0); err != nil {
			t.Error(err)
		}
	})
	close(start)
	workers.Wait()
	got, err := s.Get("k")
	if err != nil || string(got.Data) != "new" {
		t.Fatalf("GET after sweep and overwrite = %q, %v", got.Data, err)
	}
}

func TestShardRoutingAndTransactionOrder(t *testing.T) {
	store := NewMemoryStore(8)
	seen := make(map[int]string)
	for i := range 256 {
		key := "routing/" + strconv.Itoa(i)
		index := store.shardIndex(key)
		seen[index] = key
		if err := store.Set(key, NewStringValue([]byte(key)), 0); err != nil {
			t.Fatal(err)
		}
		results, err := store.ExecuteTx([]TxOperation{{Op: TxGet, Key: key}})
		if err != nil || len(results) != 1 || results[0].Err != nil || string(results[0].Value.Data) != key {
			t.Fatalf("GET %q via transaction: %+v, %v", key, results, err)
		}
	}
	if len(seen) != 8 {
		t.Fatalf("256 independent keys use %d shards, want 8", len(seen))
	}
	first, second := seen[0], seen[1]
	tx := []TxOperation{
		{Op: TxGet, Key: "missing"},
		{Op: TxSet, Key: first, Value: NewStringValue([]byte("new"))},
		{Op: TxGet, Key: first},
		{Op: TxSetNX, Key: first, Value: NewStringValue([]byte("must not overwrite"))},
		{Op: TxDel, Key: second},
		{Op: TxGet, Key: second},
	}
	results, err := store.ExecuteTx(tx)
	if err != nil || len(results) != len(tx) {
		t.Fatalf("ExecuteTx = %+v, %v", results, err)
	}
	if !errors.Is(results[0].Err, ErrEntryNotFound) || results[1].Err != nil || results[2].Err != nil || string(results[2].Value.Data) != "new" || results[3].Err != nil || results[3].Created || results[4].Err != nil || results[4].Deleted != 1 || !errors.Is(results[5].Err, ErrEntryNotFound) {
		t.Fatalf("unexpected ordered results: %+v", results)
	}
}

func TestExecuteTxRejectsEntireInvalidQueue(t *testing.T) {
	for _, tc := range []struct {
		name    string
		invalid TxOperation
		want    error
	}{
		{"unknown operation", TxOperation{Op: TxOp(255), Key: "other"}, ErrInvalidOperation},
		{"negative SETNX TTL", TxOperation{Op: TxSetNX, Key: "other", TTL: -time.Nanosecond}, ErrTTLInvalid},
		{"zero EXPIRE TTL", TxOperation{Op: TxExpire, Key: "other"}, ErrTTLInvalid},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := NewMemoryStore(4)
			ops := []TxOperation{{Op: TxSet, Key: "key", Value: NewStringValue([]byte("unexpected"))}, tc.invalid}
			got, err := store.ExecuteTx(ops)
			if got != nil || !errors.Is(err, tc.want) {
				t.Fatalf("ExecuteTx = %+v, %v; want nil, %v", got, err, tc.want)
			}
			if _, err := store.Get("key"); !errors.Is(err, ErrEntryNotFound) {
				t.Fatalf("earlier command mutated storage: Get = %v", err)
			}
		})
	}
}

func TestExecuteTxNeverExposesPartialCrossShardState(t *testing.T) {
	store := NewMemoryStore(2)
	const a, b = "a", "b"
	if store.shardIndex(a) == store.shardIndex(b) {
		t.Fatal("test requires distinct shards")
	}
	for _, key := range []string{a, b} {
		if err := store.Set(key, NewStringValue([]byte("0")), 0); err != nil {
			t.Fatal(err)
		}
	}
	start := make(chan struct{})
	done := make(chan struct{})
	var workers sync.WaitGroup
	for i, keys := range [][2]string{{a, b}, {b, a}} {
		workers.Go(func() {
			<-start
			for j := range 256 {
				value := NewStringValue([]byte(strconv.Itoa(1 + i*256 + j)))
				if _, err := store.ExecuteTx([]TxOperation{{Op: TxSet, Key: keys[0], Value: value}, {Op: TxSet, Key: keys[1], Value: value}}); err != nil {
					t.Error(err)
					return
				}
			}
		})
	}
	workers.Go(func() {
		<-start
		for range 512 {
			r, err := store.ExecuteTx([]TxOperation{{Op: TxGet, Key: a}, {Op: TxGet, Key: b}})
			if err != nil || len(r) != 2 || r[0].Err != nil || r[1].Err != nil || !bytes.Equal(r[0].Value.Data, r[1].Value.Data) {
				t.Errorf("inconsistent cross-shard state: %+v, %v", r, err)
				return
			}
		}
	})
	go func() { workers.Wait(); close(done) }()
	close(start)
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("cross-shard operations did not finish; possible deadlock")
	}
}
