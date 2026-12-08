package server

import (
	"bytes"
	"errors"
	"fmt"
	"testing"
	"time"

	"kvdb/internal/dedup"
	"kvdb/internal/protocol"
	"kvdb/internal/protocol/pb"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

type countingHandler struct {
	calls int
	fn    func(protocol.Request) protocol.Response
}

func (h *countingHandler) Handle(req protocol.Request) protocol.Response {
	h.calls++
	if h.fn != nil {
		return h.fn(req)
	}
	return protocol.Response{Header: req.Header, Status: protocol.StatusOK}
}

type trackingDeduplicator struct {
	cache         *dedup.Cache
	registerCalls int
	completeCalls int
	completeErr   error
}

func (d *trackingDeduplicator) Register(header protocol.Header, request []byte) (dedup.Result, []byte, error) {
	d.registerCalls++
	return d.cache.Register(header, request)
}

func (d *trackingDeduplicator) Complete(header protocol.Header, response []byte) error {
	d.completeCalls++
	if d.completeErr != nil {
		return d.completeErr
	}
	return d.cache.Complete(header, response)
}

func newContractServer(t *testing.T, h Handler, capacity int) (*Server, *trackingDeduplicator) {
	t.Helper()
	cache, err := dedup.NewCache(time.Minute, capacity)
	if err != nil {
		t.Fatal(err)
	}
	d := &trackingDeduplicator{cache: cache}
	return &Server{h: h, dedup: d}, d
}

func marshalPacket(t *testing.T, p *pb.Packet) []byte {
	t.Helper()
	data, err := proto.Marshal(p)
	if err != nil {
		t.Fatalf("proto.Marshal: %v", err)
	}
	return data
}

func baseRequestPacket(op pb.Operation, request *pb.Request, id uint64) *pb.Packet {
	return &pb.Packet{
		Version: 1, ClientId: 101, RequestId: id, Sequence: uint32(id),
		Op: op, Body: &pb.Packet_Request{Request: request},
	}
}

func TestWireContractReplyMatrix(t *testing.T) {
	tests := []struct {
		name           string
		packet         func(uint64) *pb.Packet
		wantStatus     protocol.Status
		wantOp         protocol.OpCode
		wantHandled    int
		wantRegistered int
	}{
		{
			name:       "PING OK",
			packet:     func(id uint64) *pb.Packet { return baseRequestPacket(pb.Operation_OPERATION_PING, &pb.Request{}, id) },
			wantStatus: protocol.StatusOK, wantOp: protocol.OpPing,
			wantHandled: 1, wantRegistered: 1,
		},
		{
			name:       "unknown opcode",
			packet:     func(id uint64) *pb.Packet { return baseRequestPacket(pb.Operation(99), &pb.Request{}, id) },
			wantStatus: protocol.StatusUnknownOpCode, wantOp: protocol.OpCode(99),
		},
		{
			name: "unsupported version",
			packet: func(id uint64) *pb.Packet {
				p := baseRequestPacket(pb.Operation_OPERATION_PING, &pb.Request{}, id)
				p.Version = 2
				return p
			},
			wantStatus: protocol.StatusUnsupportedVersion, wantOp: protocol.OpPing,
		},
		{
			name: "extra GET argument",
			packet: func(id uint64) *pb.Packet {
				return baseRequestPacket(pb.Operation_OPERATION_GET, &pb.Request{Key: []byte("k"), Value: []byte("unexpected")}, id)
			},
			wantStatus: protocol.StatusBadRequest, wantOp: protocol.OpGet,
		},
		{
			name: "EXPIRE TTL zero",
			packet: func(id uint64) *pb.Packet {
				return baseRequestPacket(pb.Operation_OPERATION_EXPIRE, &pb.Request{Key: []byte("k")}, id)
			},
			wantStatus: protocol.StatusInvalidArgument, wantOp: protocol.OpExpire,
		},
		{
			name: "KEYS cursor nonzero",
			packet: func(id uint64) *pb.Packet {
				return baseRequestPacket(pb.Operation_OPERATION_KEYS, &pb.Request{Cursor: 1}, id)
			},
			wantStatus: protocol.StatusInvalidArgument, wantOp: protocol.OpKeys,
		},
		{
			name: "KEYS limit nonzero",
			packet: func(id uint64) *pb.Packet {
				return baseRequestPacket(pb.Operation_OPERATION_KEYS, &pb.Request{Limit: 1}, id)
			},
			wantStatus: protocol.StatusInvalidArgument, wantOp: protocol.OpKeys,
		},
		{
			name: "field exceeds command limit but packet fits datagram limit",
			packet: func(id uint64) *pb.Packet {
				return baseRequestPacket(pb.Operation_OPERATION_SET, &pb.Request{Key: []byte("k"), Value: make([]byte, protocol.MaxValueLen+1)}, id)
			},
			wantStatus: protocol.StatusTooLarge, wantOp: protocol.OpSet,
		},
	}

	for i, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			h := &countingHandler{}
			s, d := newContractServer(t, h, 16)
			wire := marshalPacket(t, tc.packet(uint64(i+1)))
			if len(wire) > protocol.MaxPacketSize {
				t.Fatalf("fixture is too large: %d bytes", len(wire))
			}
			encoded, err := s.handlePacket(wire)
			if err != nil {
				t.Fatalf("handlePacket: %v", err)
			}
			resp, err := protocol.DecodeResponse(encoded)
			if err != nil {
				t.Fatalf("DecodeResponse: %v; bytes=%x", err, encoded)
			}
			if resp.Status != tc.wantStatus {
				t.Errorf("Status = %s, want %s", resp.Status, tc.wantStatus)
			}
			if resp.Header.Op != tc.wantOp || resp.Header.ClientID != 101 || resp.Header.RequestID != uint64(i+1) || resp.Header.Sequence != uint32(i+1) {
				t.Errorf("response correlation header = %#v", resp.Header)
			}
			if len(encoded) > protocol.MaxPacketSize {
				t.Errorf("response has %d bytes, limit is %d", len(encoded), protocol.MaxPacketSize)
			}
			if resp.Status != protocol.StatusOK && resp.Message == "" {
				t.Error("error response has an empty Message")
			}
			if h.calls != tc.wantHandled {
				t.Errorf("Handler calls = %d, want %d", h.calls, tc.wantHandled)
			}
			if d.registerCalls != tc.wantRegistered {
				t.Errorf("Dedup Register calls = %d, want %d", d.registerCalls, tc.wantRegistered)
			}
		})
	}
}

func TestWireContractDropsPacketsWithoutSafeReplyMetadata(t *testing.T) {
	h := &countingHandler{}
	s, d := newContractServer(t, h, 4)
	validResponse := &pb.Packet{
		Version: 1, ClientId: 1, RequestId: 2, Sequence: 3,
		Op:   pb.Operation_OPERATION_PING,
		Body: &pb.Packet_Response{Response: &pb.Response{Status: pb.Status_STATUS_OK}},
	}
	zeroID := baseRequestPacket(pb.Operation_OPERATION_PING, &pb.Request{}, 2)
	zeroID.RequestId = 0
	noBody := baseRequestPacket(pb.Operation_OPERATION_PING, &pb.Request{}, 3)
	noBody.Body = nil
	large := marshalPacket(t, baseRequestPacket(pb.Operation_OPERATION_PING, &pb.Request{}, 4))
	large = append(large, make([]byte, protocol.MaxPacketSize+1-len(large))...)

	tests := []struct {
		name string
		data []byte
	}{
		{name: "empty", data: nil},
		{name: "malformed protobuf", data: []byte{0xff}},
		{name: "missing body", data: marshalPacket(t, noBody)},
		{name: "incoming response", data: marshalPacket(t, validResponse)},
		{name: "zero request id", data: marshalPacket(t, zeroID)},
		{name: "oversized datagram", data: large},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			response, err := s.handlePacket(tc.data)
			if err != nil {
				t.Fatalf("handlePacket returned error for discard case: %v", err)
			}
			if len(response) != 0 {
				t.Fatalf("got a %d-byte response, want packet dropped", len(response))
			}
		})
	}
	if h.calls != 0 || d.registerCalls != 0 {
		t.Fatalf("invalid packets reached Handler/Dedup: handler=%d register=%d", h.calls, d.registerCalls)
	}
}

func TestNotFoundResponsesAreCachedAsEmptyMessage(t *testing.T) {
	ops := []protocol.OpCode{protocol.OpGet, protocol.OpTTL, protocol.OpExpire}
	for i, op := range ops {
		t.Run(op.String(), func(t *testing.T) {
			h := &countingHandler{fn: func(req protocol.Request) protocol.Response {
				return protocol.Response{Header: req.Header, Status: protocol.StatusNotFound}
			}}
			s, _ := newContractServer(t, h, 4)
			req := protocol.Request{Header: protocol.Header{Op: op, ClientID: 8, RequestID: uint64(i + 1), Sequence: uint32(i + 1)}, Key: []byte("missing")}
			if op == protocol.OpExpire {
				req.TTLMs = 1
			}
			wire, err := protocol.EncodeRequest(req)
			if err != nil {
				t.Fatal(err)
			}
			first, err := s.handlePacket(wire)
			if err != nil {
				t.Fatal(err)
			}
			resp, err := protocol.DecodeResponse(first)
			if err != nil || resp.Status != protocol.StatusNotFound || resp.Message != "" {
				t.Fatalf("first response=%#v decodeErr=%v, want NOT_FOUND with empty Message", resp, err)
			}
			second, err := s.handlePacket(wire)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(first, second) {
				t.Fatal("completed duplicate did not return byte-identical cached response")
			}
			if h.calls != 1 {
				t.Fatalf("Handler calls=%d, want 1", h.calls)
			}
		})
	}
}

func TestCacheFullReturnsServerBusyWithoutChangingCompletedEntry(t *testing.T) {
	h := &countingHandler{}
	s, _ := newContractServer(t, h, 1)
	firstReq := protocol.Request{Header: protocol.Header{Op: protocol.OpSet, ClientID: 1, RequestID: 1, Sequence: 1}, Key: []byte("first"), Value: []byte("persisted")}
	firstWire, err := protocol.EncodeRequest(firstReq)
	if err != nil {
		t.Fatal(err)
	}
	original, err := s.handlePacket(firstWire)
	if err != nil {
		t.Fatal(err)
	}

	newReq := protocol.Request{Header: protocol.Header{Op: protocol.OpSet, ClientID: 1, RequestID: 2, Sequence: 2}, Key: []byte("rejected"), Value: []byte("must-not-run")}
	newWire, err := protocol.EncodeRequest(newReq)
	if err != nil {
		t.Fatal(err)
	}
	busyWire, err := s.handlePacket(newWire)
	if err != nil {
		t.Fatal(err)
	}
	busy, err := protocol.DecodeResponse(busyWire)
	if err != nil || busy.Status != protocol.StatusServerBusy || busy.Message == "" {
		t.Fatalf("CacheFull response=%#v err=%v, want SERVER_BUSY", busy, err)
	}
	if h.calls != 1 {
		t.Fatalf("Handler calls after full-cache request=%d, want 1", h.calls)
	}
	replay, err := s.handlePacket(firstWire)
	if err != nil || !bytes.Equal(replay, original) {
		t.Fatalf("previous Completed response changed: err=%v", err)
	}
}

func TestRequestConflictUsesOriginalSerializedBytes(t *testing.T) {
	h := &countingHandler{}
	s, _ := newContractServer(t, h, 4)
	req := protocol.Request{Header: protocol.Header{Op: protocol.OpSet, ClientID: 77, RequestID: 88, Sequence: 99}, Key: []byte("k"), Value: []byte("v")}
	original, err := protocol.EncodeRequest(req)
	if err != nil {
		t.Fatal(err)
	}
	first, err := s.handlePacket(original)
	if err != nil {
		t.Fatal(err)
	}

	alternate := reverseProtobufFields(t, original)
	decodedA, errA := protocol.DecodeRequest(original)
	decodedB, errB := protocol.DecodeRequest(alternate)
	if errA != nil || errB != nil || decodedA.Header != decodedB.Header || !bytes.Equal(decodedA.Key, decodedB.Key) || !bytes.Equal(decodedA.Value, decodedB.Value) {
		t.Fatalf("test packets are not semantically equivalent: %#v/%v versus %#v/%v", decodedA, errA, decodedB, errB)
	}
	if bytes.Equal(original, alternate) {
		t.Fatal("alternate protobuf representation unexpectedly equals original bytes")
	}
	conflictWire, err := s.handlePacket(alternate)
	if err != nil {
		t.Fatal(err)
	}
	conflict, err := protocol.DecodeResponse(conflictWire)
	if err != nil || conflict.Status != protocol.StatusRequestConflict {
		t.Fatalf("wire representation conflict=%#v err=%v", conflict, err)
	}
	if h.calls != 1 {
		t.Fatalf("Handler calls=%d, want 1", h.calls)
	}
	replay, err := s.handlePacket(original)
	if err != nil || !bytes.Equal(replay, first) {
		t.Fatalf("original completed request was modified: err=%v", err)
	}
}

func reverseProtobufFields(t *testing.T, data []byte) []byte {
	t.Helper()
	var fields [][]byte
	for len(data) > 0 {
		num, wireType, tagLen := protowire.ConsumeTag(data)
		if tagLen < 0 {
			t.Fatalf("ConsumeTag: %v", protowire.ParseError(tagLen))
		}
		valueLen := protowire.ConsumeFieldValue(num, wireType, data[tagLen:])
		if valueLen < 0 {
			t.Fatalf("ConsumeFieldValue: %v", protowire.ParseError(valueLen))
		}
		fieldLen := tagLen + valueLen
		fields = append(fields, bytes.Clone(data[:fieldLen]))
		data = data[fieldLen:]
	}
	var result []byte
	for i := len(fields) - 1; i >= 0; i-- {
		result = append(result, fields[i]...)
	}
	return result
}

func TestInvalidExpireDoesNotRegisterOrExecute(t *testing.T) {
	h := &countingHandler{}
	s, d := newContractServer(t, h, 4)
	wire, err := proto.Marshal(baseRequestPacket(pb.Operation_OPERATION_EXPIRE, &pb.Request{Key: []byte("k")}, 1))
	if err != nil {
		t.Fatal(err)
	}
	response, err := s.handlePacket(wire)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := protocol.DecodeResponse(response)
	if err != nil || decoded.Status != protocol.StatusInvalidArgument || decoded.Message == "" {
		t.Fatalf("invalid EXPIRE response=%#v err=%v", decoded, err)
	}
	if h.calls != 0 || d.registerCalls != 0 {
		t.Fatalf("invalid EXPIRE reached Handler/Dedup: handler=%d register=%d", h.calls, d.registerCalls)
	}
}

func TestInvalidHandlerResponseIsReplacedAndCached(t *testing.T) {
	h := &countingHandler{fn: func(req protocol.Request) protocol.Response {
		return protocol.Response{Header: req.Header, Status: protocol.StatusOK, Deleted: 2}
	}}
	s, d := newContractServer(t, h, 4)
	req := protocol.Request{Header: protocol.Header{Op: protocol.OpDel, ClientID: 3, RequestID: 4, Sequence: 5}, Key: []byte("k")}
	wire, err := protocol.EncodeRequest(req)
	if err != nil {
		t.Fatal(err)
	}
	first, err := s.handlePacket(wire)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := protocol.DecodeResponse(first)
	if err != nil || resp.Status != protocol.StatusInternalError || resp.Message == "" {
		t.Fatalf("fallback response=%#v err=%v", resp, err)
	}
	if d.completeCalls != 1 {
		t.Fatalf("Complete calls=%d, want 1", d.completeCalls)
	}
	second, err := s.handlePacket(wire)
	if err != nil || !bytes.Equal(first, second) {
		t.Fatalf("cached fallback response mismatch: err=%v", err)
	}
	if h.calls != 1 {
		t.Fatalf("Handler calls=%d, want 1", h.calls)
	}
}

func TestInFlightDuplicateDoesNotExecuteUntilCompleted(t *testing.T) {
	h := &countingHandler{}
	s, d := newContractServer(t, h, 4)
	req := protocol.Request{Header: protocol.Header{Op: protocol.OpPing, ClientID: 4, RequestID: 5, Sequence: 6}}
	wire, err := protocol.EncodeRequest(req)
	if err != nil {
		t.Fatal(err)
	}
	result, _, err := d.cache.Register(req.Header, wire)
	if err != nil || result != dedup.New {
		t.Fatalf("pre-register = (%v, %v), want New", result, err)
	}
	response, err := s.handlePacket(wire)
	if err != nil || response != nil {
		t.Fatalf("IN_FLIGHT duplicate = (%x, %v), want no response", response, err)
	}
	if h.calls != 0 {
		t.Fatalf("Handler calls for IN_FLIGHT duplicate=%d, want 0", h.calls)
	}
	cached, err := protocol.EncodeResponse(protocol.Response{Header: req.Header, Status: protocol.StatusOK})
	if err != nil {
		t.Fatal(err)
	}
	if err := d.cache.Complete(req.Header, cached); err != nil {
		t.Fatal(err)
	}
	response, err = s.handlePacket(wire)
	if err != nil || !bytes.Equal(response, cached) {
		t.Fatalf("after Complete response mismatch: %v", err)
	}
}

func TestCompleteFailureDoesNotReexecuteInFlightCommand(t *testing.T) {
	h := &countingHandler{}
	s, d := newContractServer(t, h, 4)
	d.completeErr = errors.New("synthetic Complete failure")
	req := protocol.Request{Header: protocol.Header{Op: protocol.OpPing, ClientID: 10, RequestID: 11, Sequence: 12}}
	wire, err := protocol.EncodeRequest(req)
	if err != nil {
		t.Fatal(err)
	}
	if response, err := s.handlePacket(wire); response != nil || err == nil {
		t.Fatalf("Complete failure = (%x, %v), want error", response, err)
	}
	if response, err := s.handlePacket(wire); response != nil || err != nil {
		t.Fatalf("retry while IN_FLIGHT = (%x, %v), want no response/no error", response, err)
	}
	if h.calls != 1 {
		t.Fatalf("Handler calls=%d, want exactly 1", h.calls)
	}
}

func FuzzPacketHandling(f *testing.F) {
	seedRequests := []protocol.Request{
		{Header: protocol.Header{Op: protocol.OpPing, ClientID: 1, RequestID: 1, Sequence: 1}},
		{Header: protocol.Header{Op: protocol.OpSet, ClientID: 2, RequestID: 2, Sequence: 2}, Key: []byte("binary"), Value: []byte{0, 0xff}},
		{Header: protocol.Header{Op: protocol.OpGet, ClientID: 3, RequestID: 3, Sequence: 3}, Key: []byte("missing")},
		{Header: protocol.Header{Op: protocol.OpKeys, ClientID: 4, RequestID: 4, Sequence: 4}, Pattern: `.*`},
	}
	for _, req := range seedRequests {
		wire, err := protocol.EncodeRequest(req)
		if err != nil {
			f.Fatal(err)
		}
		f.Add(wire)
	}
	f.Add([]byte(nil))
	f.Add([]byte{0xff})
	f.Add(make([]byte, protocol.MaxPacketSize-1))
	f.Add(make([]byte, protocol.MaxPacketSize))
	f.Add(make([]byte, protocol.MaxPacketSize+1))
	validSeed, err := protocol.EncodeRequest(protocol.Request{Header: protocol.Header{Op: protocol.OpSet, ClientID: 90, RequestID: 91, Sequence: 92}, Key: []byte("binary"), Value: []byte{0, 0xff}})
	if err != nil {
		f.Fatal(err)
	}
	f.Add(validSeed[:len(validSeed)-1]) // truncated Protobuf
	f.Add(marshalPacketForFuzz(f, &pb.Packet{Version: 1, ClientId: 7, RequestId: 8, Sequence: 9, Op: pb.Operation(99), Body: &pb.Packet_Request{Request: &pb.Request{}}}))
	f.Add(marshalPacketForFuzz(f, &pb.Packet{Version: 1, ClientId: 10, RequestId: 11, Sequence: 12, Op: pb.Operation_OPERATION_PING}))                                                                                 // missing body
	f.Add(marshalPacketForFuzz(f, &pb.Packet{Version: 1, ClientId: 13, RequestId: 14, Sequence: 15, Op: pb.Operation_OPERATION_PING, Body: &pb.Packet_Response{Response: &pb.Response{Status: pb.Status_STATUS_OK}}})) // client sent a Response

	f.Fuzz(func(t *testing.T, data []byte) {
		h := &countingHandler{fn: func(req protocol.Request) protocol.Response {
			return protocol.Response{Header: req.Header, Status: protocol.StatusInternalError, Message: "fuzz handler"}
		}}
		cache, err := dedup.NewCache(time.Minute, 32)
		if err != nil {
			t.Fatal(err)
		}
		s := &Server{h: h, dedup: cache}
		_, decodeErr := protocol.DecodeRequest(data)
		response, err := s.handlePacket(data)
		if err != nil {
			t.Fatalf("handlePacket panicked or returned unexpected error: %v", err)
		}
		if decodeErr != nil && h.calls != 0 {
			t.Fatalf("invalid packet invoked Handler %d times", h.calls)
		}
		if decodeErr == nil && h.calls != 1 {
			t.Fatalf("valid packet Handler calls=%d, want 1", h.calls)
		}
		if len(response) > protocol.MaxPacketSize {
			t.Fatalf("response length %d exceeds %d", len(response), protocol.MaxPacketSize)
		}
		if len(response) != 0 {
			decoded, err := protocol.DecodeResponse(response)
			if err != nil {
				t.Fatalf("server emitted invalid response: %v", err)
			}
			if decoded.Header.ClientID == 0 || decoded.Header.RequestID == 0 || decoded.Header.Sequence == 0 {
				t.Fatalf("response has invalid correlation header: %#v", decoded.Header)
			}
		}

		// A malformed or adversarial packet must not poison the server instance.
		ping := protocol.Request{Header: protocol.Header{Op: protocol.OpPing, ClientID: 999, RequestID: 1000, Sequence: 1001}}
		pingWire, err := protocol.EncodeRequest(ping)
		if err != nil {
			t.Fatal(err)
		}
		pingResponse, err := s.handlePacket(pingWire)
		if err != nil {
			t.Fatalf("server did not recover for follow-up PING: %v", err)
		}
		if len(pingResponse) == 0 {
			t.Fatal("server dropped follow-up valid PING")
		}
		decodedPing, err := protocol.DecodeResponse(pingResponse)
		if err != nil || decodedPing.Header != ping.Header {
			t.Fatalf("follow-up PING response=%#v err=%v", decodedPing, err)
		}
	})
}

func marshalPacketForFuzz(f *testing.F, p *pb.Packet) []byte {
	f.Helper()
	data, err := proto.Marshal(p)
	if err != nil {
		f.Fatal(err)
	}
	return data
}

func TestContractTestHelpersHaveUniqueWireFieldOrder(t *testing.T) {
	// Keep the helper's alternate encoding independent of a particular packet.
	wire, err := protocol.EncodeRequest(protocol.Request{Header: protocol.Header{Op: protocol.OpPing, ClientID: 1, RequestID: 2, Sequence: 3}})
	if err != nil {
		t.Fatal(err)
	}
	alternate := reverseProtobufFields(t, wire)
	if bytes.Equal(wire, alternate) {
		t.Fatal(fmt.Sprintf("protobuf field order did not change: %x", wire))
	}
}
