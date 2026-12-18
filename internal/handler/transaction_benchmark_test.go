package handler_test

import (
	"fmt"
	"testing"

	"kvdb/internal/handler"
	"kvdb/internal/protocol"
	"kvdb/internal/storage"
)

func BenchmarkTransactionHandlerComparison(b *testing.B) {
	newHandler := func(tb *testing.B) *handler.Handler {
		tb.Helper()
		h, err := handler.New(storage.NewMemoryStore())
		if err != nil {
			tb.Fatal(err)
		}
		return h
	}

	b.Run("single_SET_GET", func(b *testing.B) {
		h := newHandler(b)
		set := protocol.Request{Header: protocol.Header{Op: protocol.OpSet}, Key: []byte("k"), Value: []byte("value")}
		get := protocol.Request{Header: protocol.Header{Op: protocol.OpGet}, Key: []byte("k")}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if resp := h.Handle(set); resp.Status != protocol.StatusOK {
				b.Fatalf("SET status = %s", resp.Status)
			}
			if resp := h.Handle(get); resp.Status != protocol.StatusOK {
				b.Fatalf("GET status = %s", resp.Status)
			}
		}
	})

	items := make([]protocol.BatchItem, 0, 8)
	for i := 0; i < 4; i++ {
		key := []byte(fmt.Sprintf("key:%d", i))
		items = append(items, protocol.BatchItem{Op: protocol.OpSet, Key: key, Value: []byte("value")})
	}
	for i := 0; i < 4; i++ {
		key := []byte(fmt.Sprintf("key:%d", i))
		items = append(items, protocol.BatchItem{Op: protocol.OpGet, Key: key})
	}

	b.Run("BATCH_8_operations", func(b *testing.B) {
		h := newHandler(b)
		req := protocol.Request{Header: protocol.Header{Op: protocol.OpBatch}, BatchItems: items}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if resp := h.Handle(req); resp.Status != protocol.StatusOK || len(resp.BatchResults) != len(items) {
				b.Fatalf("BATCH response = %#v", resp)
			}
		}
	})

	b.Run("TX_8_operations", func(b *testing.B) {
		h := newHandler(b)
		req := protocol.Request{Header: protocol.Header{Op: protocol.OpTx}, BatchItems: items}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if resp := h.Handle(req); resp.Status != protocol.StatusOK || len(resp.BatchResults) != len(items) {
				b.Fatalf("TX response = %#v", resp)
			}
		}
	})
}
