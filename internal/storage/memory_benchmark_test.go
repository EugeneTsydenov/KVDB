package storage

import (
	"fmt"
	"sync/atomic"
	"testing"
	"time"
)

func benchmarkStoreWithKeys(b *testing.B, count int) *MemoryStore {
	b.Helper()
	store := NewMemoryStore()
	value := NewStringValue([]byte("benchmark-value"))
	for i := 0; i < count; i++ {
		key := fmt.Sprintf("key:%08d", i)
		if err := store.Set(key, value, 0); err != nil {
			b.Fatal(err)
		}
	}
	return store
}

func BenchmarkMemoryStoreGetValue(b *testing.B) {
	for _, tc := range []struct {
		name  string
		value []byte
	}{
		{name: "small", value: []byte("value")},
		{name: "large", value: make([]byte, 1024)},
	} {
		b.Run(tc.name, func(b *testing.B) {
			store := NewMemoryStore()
			if err := store.Set("key", NewStringValue(tc.value), 0); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				if _, err := store.Get("key"); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkMemoryStoreKeysByTableSize(b *testing.B) {
	for _, count := range []int{100, 1000, 10000} {
		b.Run(fmt.Sprintf("keys_%d", count), func(b *testing.B) {
			store := benchmarkStoreWithKeys(b, count)
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				if _, err := store.Keys(`^key:`); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkMemoryStoreSetNXExisting(b *testing.B) {
	store := NewMemoryStore()
	if err := store.Set("existing", NewStringValue([]byte("winner")), 0); err != nil {
		b.Fatal(err)
	}
	value := NewStringValue([]byte("loser"))
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		created, err := store.SetNX("existing", value, 0)
		if err != nil || created {
			b.Fatalf("SetNX existing = (%v, %v), want (false, nil)", created, err)
		}
	}
}

func BenchmarkMemoryStoreParallelSameKey(b *testing.B) {
	store := NewMemoryStore()
	value := NewStringValue([]byte("value"))
	if err := store.Set("shared", value, 0); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if err := store.Set("shared", value, 0); err != nil {
				b.Error(err)
				return
			}
			if _, err := store.Get("shared"); err != nil {
				b.Error(err)
				return
			}
		}
	})
}

func BenchmarkMemoryStoreParallelIndependentKeys(b *testing.B) {
	store := NewMemoryStore()
	value := NewStringValue([]byte("value"))
	var sequence atomic.Uint64
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			key := fmt.Sprintf("worker:%d", sequence.Add(1)%1024)
			if err := store.Set(key, value, 0); err != nil {
				b.Error(err)
				return
			}
			if _, err := store.Get(key); err != nil {
				b.Error(err)
				return
			}
		}
	})
}

func BenchmarkMemoryStoreDeleteExpiredBatchWithReplenishment(b *testing.B) {
	store := NewMemoryStore()
	const sampleSize = 256
	value := NewStringValue([]byte("expired"))
	populate := func() {
		store.mu.Lock()
		defer store.mu.Unlock()
		for i := 0; i < sampleSize; i++ {
			store.entries[fmt.Sprintf("expired:%04d", i)] = Entry{
				Value:     value.Clone(),
				ExpiresAt: time.Now().Add(-time.Second),
			}
		}
	}
	populate()
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		deleted := store.DeleteExpiredBatch(sampleSize)
		if deleted != sampleSize {
			b.Fatalf("DeleteExpiredBatch = %d, want %d", deleted, sampleSize)
		}
		b.StopTimer()
		populate()
		b.StartTimer()
	}
}
