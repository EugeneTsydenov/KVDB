package protocol_test

import (
	"bytes"
	"fmt"
	"testing"

	"kvdb/internal/protocol"
)

func BenchmarkProtocolEncodeDecodeRequest(b *testing.B) {
	cases := []struct {
		name string
		req  protocol.Request
	}{
		{
			name: "PING",
			req:  protocol.Request{Header: protocol.Header{Op: protocol.OpPing, ClientID: 1, RequestID: 1, Sequence: 1}},
		},
		{
			name: "large_SET",
			req: protocol.Request{
				Header: protocol.Header{Op: protocol.OpSet, ClientID: 1, RequestID: 2, Sequence: 2},
				Key:    []byte("benchmark-key"), Value: bytes.Repeat([]byte{0xa5}, protocol.MaxValueLen),
				TTLMs: protocol.MaxTTLMs,
			},
		},
	}
	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				wire, err := protocol.EncodeRequest(tc.req)
				if err != nil {
					b.Fatal(err)
				}
				if _, err := protocol.DecodeRequest(wire); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkProtocolEncodeResponseKeys(b *testing.B) {
	keys := make([]string, 30)
	for i := range keys {
		keys[i] = fmt.Sprintf("key:%03d:%s", i, bytes.Repeat([]byte{'x'}, 16))
	}
	response := protocol.Response{
		Header: protocol.Header{Op: protocol.OpKeys, ClientID: 1, RequestID: 1, Sequence: 1},
		Status: protocol.StatusOK, Keys: keys,
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		wire, err := protocol.EncodeResponse(response)
		if err != nil {
			b.Fatal(err)
		}
		if _, err := protocol.DecodeResponse(wire); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkProtocolEncodeResponseTooLargeFallback(b *testing.B) {
	keys := make([]string, 8)
	for i := range keys {
		keys[i] = fmt.Sprintf("key:%d:%s", i, bytes.Repeat([]byte{'y'}, protocol.MaxKeyLen-8))
	}
	response := protocol.Response{
		Header: protocol.Header{Op: protocol.OpKeys, ClientID: 1, RequestID: 1, Sequence: 1},
		Status: protocol.StatusOK, Keys: keys,
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		wire, err := protocol.EncodeResponse(response)
		if err != nil {
			b.Fatal(err)
		}
		decoded, err := protocol.DecodeResponse(wire)
		if err != nil {
			b.Fatal(err)
		}
		if decoded.Status != protocol.StatusTooLarge {
			b.Fatalf("fallback status = %s, want TOO_LARGE", decoded.Status)
		}
	}
}
