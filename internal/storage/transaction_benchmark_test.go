package storage

import (
	"fmt"
	"testing"
	"time"
)

func BenchmarkTransaction(b *testing.B) {
	for _, operationCount := range []int{1, 4, 16} {
		for _, withTTL := range []bool{false, true} {
			for _, repeatedKey := range []bool{false, true} {
				name := fmt.Sprintf("ops=%d/ttl=%t/repeated_key=%t", operationCount, withTTL, repeatedKey)
				b.Run(name, func(b *testing.B) {
					store := NewMemoryStore()
					ops := make([]TxOperation, operationCount)
					ttl := time.Duration(0)
					if withTTL {
						ttl = time.Hour
					}
					for i := range ops {
						key := fmt.Sprintf("key:%d", i)
						if repeatedKey {
							key = "key:shared"
						}
						if i%2 == 0 {
							ops[i] = txSet(key, []byte("benchmark-value"), ttl)
						} else {
							ops[i] = txGet(key)
						}
						if err := store.Set(key, NewStringValue([]byte("seed")), ttl); err != nil {
							b.Fatal(err)
						}
					}
					b.ReportAllocs()
					b.ResetTimer()
					for i := 0; i < b.N; i++ {
						if _, err := store.ExecuteTransaction(ops); err != nil {
							b.Fatal(err)
						}
					}
				})
			}
		}
	}
}

// This comparison measures storage-call overhead for the same SET/GET work.
// The sequential cases are a storage-level analogue of the non-atomic BATCH
// path; protocol serialization and UDP costs are intentionally excluded.
func BenchmarkTransactionSequentialComparison(b *testing.B) {
	b.Run("sequential_SET_GET", func(b *testing.B) {
		store := NewMemoryStore()
		value := NewStringValue([]byte("value"))
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if err := store.Set("k", value, 0); err != nil {
				b.Fatal(err)
			}
			if _, err := store.Get("k"); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("transaction_SET_GET", func(b *testing.B) {
		store := NewMemoryStore()
		ops := []TxOperation{txSet("k", []byte("value"), 0), txGet("k")}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, err := store.ExecuteTransaction(ops); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("sequential_4_operations", func(b *testing.B) {
		store := NewMemoryStore()
		keys := []string{"a", "b", "c", "d"}
		value := NewStringValue([]byte("value"))
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			for _, key := range keys {
				if err := store.Set(key, value, 0); err != nil {
					b.Fatal(err)
				}
			}
			for _, key := range keys {
				if _, err := store.Get(key); err != nil {
					b.Fatal(err)
				}
			}
		}
	})

	b.Run("transaction_8_operations", func(b *testing.B) {
		store := NewMemoryStore()
		ops := make([]TxOperation, 0, 8)
		for _, key := range []string{"a", "b", "c", "d"} {
			ops = append(ops, txSet(key, []byte("value"), 0))
		}
		for _, key := range []string{"a", "b", "c", "d"} {
			ops = append(ops, txGet(key))
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, err := store.ExecuteTransaction(ops); err != nil {
				b.Fatal(err)
			}
		}
	})
}
