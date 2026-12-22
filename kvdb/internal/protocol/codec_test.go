package protocol

import (
	"errors"
	"math"
	"reflect"
	"testing"

	"kvdb/internal/protocol/pb"
)

func TestPacketCodecRoundTrip(t *testing.T) {
	for _, tc := range []struct {
		name   string
		packet Packet
	}{
		{"SET request", Packet{RequestID: math.MaxUint64, Op: OpSet, Request: &Request{Key: []byte{0, 255}, Value: []byte{255, 0}, TTLMs: 12}}},
		{"GET response", Packet{RequestID: 12, Op: OpGet, Response: &Response{Status: StatusOK, Value: []byte{0, 255}}}},
		{"BATCH request", Packet{RequestID: 2, Op: OpBatch, Request: &Request{BatchItems: []BatchItem{{Op: OpSet, Key: []byte("k"), Value: []byte("v"), TTLMs: 10}, {Op: OpGet, Key: []byte("k")}}}}},
		{"BATCH response", Packet{RequestID: 2, Op: OpBatch, Response: &Response{Status: StatusOK, BatchResults: []BatchResult{{Op: OpDel, Status: StatusOK, Deleted: 1}, {Op: OpTTL, Status: StatusOK, TTLMs: -1}}}}},
		{"EXEC response", Packet{RequestID: 3, Op: OpExec, Response: &Response{Status: StatusOK, BatchResults: []BatchResult{{Op: OpGet, Status: StatusNotFound, Message: "missing"}, {Op: OpSetNX, Status: StatusNotSet}}}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tc.packet.Version = 1
			pbPacket, err := tc.packet.ToPbPacket()
			if err != nil {
				t.Fatal(err)
			}
			encoded, err := Encode(pbPacket)
			if err != nil {
				t.Fatal(err)
			}
			decoded, err := Decode(encoded)
			if err != nil {
				t.Fatal(err)
			}
			if err := ValidatePacket(decoded); err != nil {
				t.Fatal(err)
			}
			got, err := PacketFromPb(decoded)
			if err != nil || !reflect.DeepEqual(got, tc.packet) {
				t.Fatalf("got %#v, error %v; packet differs from input", got, err)
			}
		})
	}
}

func TestPacketRejectsInvalidEnvelopeAndEncoding(t *testing.T) {
	validBody := &pb.Packet_Request{Request: &pb.Request{}}
	for _, tc := range []struct {
		name string
		pkt  *pb.Packet
		want error
	}{
		{"nil", nil, ErrBadRequest},
		{"zero ID", &pb.Packet{Op: OpPing.ToPbOperation(), Body: validBody}, ErrBadRequest},
		{"no body", &pb.Packet{RequestId: 1, Op: OpPing.ToPbOperation()}, ErrBadRequest},
		{"typed nil body", &pb.Packet{RequestId: 1, Op: OpPing.ToPbOperation(), Body: (*pb.Packet_Request)(nil)}, ErrBadRequest},
		{"missing nested response", &pb.Packet{RequestId: 1, Op: OpPing.ToPbOperation(), Body: &pb.Packet_Response{}}, ErrBadRequest},
		{"unknown wire opcode", &pb.Packet{RequestId: 1, Op: pb.Operation(999), Body: validBody}, ErrUnknownOpcode},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := ValidatePacket(tc.pkt); !errors.Is(err, tc.want) {
				t.Fatalf("got %v, want %v", err, tc.want)
			}
		})
	}
	for _, pkt := range []Packet{{}, {Request: &Request{}, Response: &Response{}}} {
		if _, err := pkt.ToPbPacket(); !errors.Is(err, ErrBadRequest) {
			t.Errorf("ambiguous body: %v", err)
		}
	}
	if _, err := Encode(nil); !errors.Is(err, ErrBadRequest) {
		t.Errorf("Encode(nil): %v", err)
	}
	if _, err := Decode(nil); !errors.Is(err, ErrBadRequest) {
		t.Errorf("Decode(nil): %v", err)
	}
	if _, err := Decode([]byte{0x0a, 0x04, 0x00}); err == nil {
		t.Error("Decode accepted truncated protobuf")
	}
}
