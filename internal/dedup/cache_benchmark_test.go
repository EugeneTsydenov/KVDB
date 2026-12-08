package dedup

import (
	"fmt"
	"testing"
	"time"

	"kvdb/internal/protocol"
)

func benchmarkFilledCache(b *testing.B, capacity int) (*Cache, protocol.Header, []byte, []byte) {
	b.Helper()
	cache, err := NewCache(time.Hour, capacity)
	if err != nil {
		b.Fatal(err)
	}
	var target protocol.Header
	const request = "benchmark-request-wire"
	for i := 0; i < capacity; i++ {
		header := protocol.Header{Op: protocol.OpSet, ClientID: 1, RequestID: uint64(i + 1), Sequence: uint32(i + 1)}
		if i == capacity/2 {
			target = header
		}
		if result, _, err := cache.Register(header, []byte(request)); err != nil || result != New {
			b.Fatalf("populate Register(%d) = %v, %v", i, result, err)
		}
		if err := cache.Complete(header, []byte("cached-response")); err != nil {
			b.Fatalf("populate Complete(%d): %v", i, err)
		}
	}
	return cache, target, []byte(request), []byte("different-request-wire")
}

func BenchmarkCacheRegisterCompleted(b *testing.B) {
	for _, capacity := range []int{1_000, 10_000, 100_000} {
		b.Run(fmt.Sprintf("capacity_%d", capacity), func(b *testing.B) {
			cache, header, request, _ := benchmarkFilledCache(b, capacity)
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				result, _, err := cache.Register(header, request)
				if err != nil || result != Completed {
					b.Fatalf("Register completed = %v, %v", result, err)
				}
			}
		})
	}
}

func BenchmarkCacheRegisterConflict(b *testing.B) {
	for _, capacity := range []int{1_000, 10_000, 100_000} {
		b.Run(fmt.Sprintf("capacity_%d", capacity), func(b *testing.B) {
			cache, header, _, conflict := benchmarkFilledCache(b, capacity)
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				result, _, err := cache.Register(header, conflict)
				if err != nil || result != Conflict {
					b.Fatalf("Register conflict = %v, %v", result, err)
				}
			}
		})
	}
}

func BenchmarkCacheRegisterFull(b *testing.B) {
	for _, capacity := range []int{1_000, 10_000, 100_000} {
		b.Run(fmt.Sprintf("capacity_%d", capacity), func(b *testing.B) {
			cache, _, _, _ := benchmarkFilledCache(b, capacity)
			b.ReportAllocs()
			b.ResetTimer()
			newHeader := protocol.Header{Op: protocol.OpSet, ClientID: 2, RequestID: uint64(capacity + 1), Sequence: uint32(capacity + 1)}
			for b.Loop() {
				result, _, err := cache.Register(newHeader, []byte("new-request"))
				if result != New || err != ErrCacheFull {
					b.Fatalf("Register on full cache = %v, %v, want New/ErrCacheFull", result, err)
				}
			}
		})
	}
}
