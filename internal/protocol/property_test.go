package protocol_test

import (
	"bytes"
	"math/rand"
	"testing"

	"kvdb/internal/protocol"
)

func TestGeneratedValidRequestsRoundTrip(t *testing.T) {
	t.Parallel()
	const seed int64 = 6042026
	const cases = 400
	rng := rand.New(rand.NewSource(seed))
	ops := []protocol.OpCode{
		protocol.OpPing, protocol.OpGet, protocol.OpSet, protocol.OpSetNX,
		protocol.OpDel, protocol.OpTTL, protocol.OpExpire, protocol.OpKeys,
	}

	for index := 0; index < cases; index++ {
		op := ops[rng.Intn(len(ops))]
		req := protocol.Request{
			Header: protocol.Header{Op: op, ClientID: uint64(index + 1), RequestID: uint64(index + 101), Sequence: uint32(index + 1)},
		}
		switch op {
		case protocol.OpGet, protocol.OpDel, protocol.OpTTL:
			req.Key = generatedBytes(rng, 1, protocol.MaxKeyLen)
		case protocol.OpSet, protocol.OpSetNX:
			req.Key = generatedBytes(rng, 1, protocol.MaxKeyLen)
			req.Value = generatedBytes(rng, 0, protocol.MaxValueLen)
			req.TTLMs = rng.Uint64() % (protocol.MaxTTLMs + 1)
		case protocol.OpExpire:
			req.Key = generatedBytes(rng, 1, protocol.MaxKeyLen)
			req.TTLMs = 1 + rng.Uint64()%protocol.MaxTTLMs
		case protocol.OpKeys:
			req.Pattern = `^key-[0-9]+$`
		}

		wire, err := protocol.EncodeRequest(req)
		if err != nil {
			t.Fatalf("seed=%d case=%d op=%s EncodeRequest: %v", seed, index, op, err)
		}
		if len(wire) > protocol.MaxPacketSize {
			t.Fatalf("seed=%d case=%d encoded packet length=%d exceeds limit", seed, index, len(wire))
		}
		got, err := protocol.DecodeRequest(wire)
		if err != nil {
			t.Fatalf("seed=%d case=%d DecodeRequest: %v", seed, index, err)
		}
		if got.Header != req.Header || !bytes.Equal(got.Key, req.Key) ||
			!bytes.Equal(got.Value, req.Value) || got.TTLMs != req.TTLMs || got.Pattern != req.Pattern ||
			got.Cursor != req.Cursor || got.Limit != req.Limit {
			t.Fatalf("seed=%d case=%d round-trip mismatch: got=%#v want=%#v", seed, index, got, req)
		}
	}
}

func TestNilAndEmptyByteSlicesHaveSameWireMeaning(t *testing.T) {
	t.Parallel()
	base := protocol.Request{Header: header(protocol.OpSet), Key: []byte("k")}
	nilValue := base
	emptyValue := base
	emptyValue.Value = []byte{}
	wireNil, err := protocol.EncodeRequest(nilValue)
	if err != nil {
		t.Fatal(err)
	}
	wireEmpty, err := protocol.EncodeRequest(emptyValue)
	if err != nil {
		t.Fatal(err)
	}
	decodedNil, err := protocol.DecodeRequest(wireNil)
	if err != nil {
		t.Fatal(err)
	}
	decodedEmpty, err := protocol.DecodeRequest(wireEmpty)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(decodedNil.Value, decodedEmpty.Value) || len(decodedNil.Value) != 0 || len(decodedEmpty.Value) != 0 {
		t.Fatalf("nil and empty values differ after round trip: %#v vs %#v", decodedNil.Value, decodedEmpty.Value)
	}
}

func generatedBytes(rng *rand.Rand, min, max int) []byte {
	length := min + rng.Intn(max-min+1)
	data := make([]byte, length)
	_, _ = rng.Read(data)
	return data
}
