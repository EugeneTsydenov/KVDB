package protocol

import (
	"errors"
	"math"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"kvdb/internal/protocol/pb"
)

func FuzzProtobufPacket(f *testing.F) {
	f.Add([]byte{0x80})
	f.Add([]byte{})
	for _, op := range []OpCode{OpPing, OpSet, OpBatch, OpExec, OpDel, OpTTL} {
		for _, p := range []*pb.Packet{
			{RequestId: 1, Op: op.ToPbOperation(), Body: &pb.Packet_Request{Request: &pb.Request{Key: []byte("key")}}},
			{RequestId: math.MaxUint64, Op: op.ToPbOperation(), Body: &pb.Packet_Response{Response: &pb.Response{Status: StatusOK.ToPbStatus()}}},
			{RequestId: 1, Op: op.ToPbOperation()},
			{Op: op.ToPbOperation(), Body: &pb.Packet_Request{Request: &pb.Request{}}},
		} {
			wire, err := Encode(p)
			if err != nil {
				f.Fatal(err)
			}
			f.Add(wire)
		}
	}
	f.Fuzz(func(t *testing.T, wire []byte) {
		if len(wire) > 64<<10 {
			return
		}
		p, err := Decode(wire)
		if err != nil {
			return
		}
		validation := ValidatePacket(p)
		if (p.GetRequestId() == 0 || p.GetBody() == nil) && !errors.Is(validation, ErrBadRequest) {
			t.Fatalf("invalid envelope accepted or wrong error: %v", validation)
		}
		// Marshal the decoded message, not the original wire encoding. Protobuf
		// permits equivalent encodings and resolves repeated oneof tags itself.
		encoded, err := Encode(p)
		if err != nil {
			t.Fatal(err)
		}
		if len(encoded) == 0 {
			if !proto.Equal(p, &pb.Packet{}) {
				t.Fatal("nonzero packet encoded as empty")
			}
			return
		}
		got, err := Decode(encoded)
		if err != nil || !proto.Equal(p, got) || !errors.Is(ValidatePacket(got), validation) {
			t.Fatalf("decode/validation round trip: %v", err)
		}
		if validation == nil {
			internal, err := PacketFromPb(p)
			if err != nil {
				t.Fatal(err)
			}
			back, err := internal.ToPbPacket()
			if err != nil || back.GetRequestId() != p.GetRequestId() || back.GetOp() != p.GetOp() || ValidatePacket(back) != nil {
				t.Fatalf("valid message did not survive mapping: %v", err)
			}
		}
	})
}

func FuzzRequestResponseValidation(f *testing.F) {
	for _, v := range []uint16{0, 1, 255, 256, 257, 1023, 1024, 1025} {
		f.Add(v, v, uint64(v), uint8(v), int32(v), int64(v))
	}
	f.Add(uint16(256), uint16(1024), uint64(math.MaxInt64/int64(time.Millisecond)), uint8(6), int32(1), int64(-1))
	f.Add(uint16(1), uint16(0), uint64(math.MaxUint64), uint8(0), int32(-1), int64(-2))
	f.Fuzz(func(t *testing.T, key, value uint16, ttl uint64, selector uint8, status int32, n int64) {
		key = key % 1026
		value = value % 2049
		req := &pb.Request{Key: make([]byte, int(key)), Value: make([]byte, int(value)), TtlMs: ttl}
		op := OpSet
		if selector&1 != 0 {
			op = OpSetNX
		}
		valid := key > 0 && key <= 256 && value <= 1024 && ttl <= uint64(math.MaxInt64/int64(time.Millisecond))
		if (ValidateRequest(op, req) == nil) != valid {
			t.Fatalf("%v key=%d value=%d ttl=%d accepted != %t", op, key, value, ttl, valid)
		}

		p := &pb.Packet{RequestId: 1, Op: pb.Operation(-1), Body: &pb.Packet_Request{Request: req}}
		if !errors.Is(ValidatePacket(p), ErrUnknownOpcode) {
			t.Fatal("accepted out-of-domain opcode")
		}

		outer := OpExec
		if selector&2 != 0 {
			outer = OpBatch
		}
		inner := OpTTL
		if selector&4 != 0 {
			inner = OpDel
		}
		r := &pb.Response{Status: StatusOK.ToPbStatus()}
		if selector&8 == 0 {
			r.BatchResults = []*pb.BatchResult{{Op: inner.ToPbOperation(), Status: pb.Status(status), TtlMs: n, Deleted: uint64(n)}}
		}
		childStatus, err := StatusFromPb(pb.Status(status))
		valid = len(r.BatchResults) == 0 && outer == OpExec
		if len(r.BatchResults) > 0 {
			valid = err == nil && (childStatus != StatusOK || (inner == OpTTL && n >= -1) || (inner == OpDel && n >= 0 && n <= 1))
		}
		if (ValidateResponse(outer, r) == nil) != valid {
			t.Fatalf("response %v, wanted valid=%t", r, valid)
		}
	})
}
