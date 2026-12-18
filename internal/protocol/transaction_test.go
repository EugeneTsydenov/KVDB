package protocol_test

import (
	"bytes"
	"errors"
	"testing"

	"kvdb/internal/protocol"
	"kvdb/internal/protocol/pb"

	"google.golang.org/protobuf/proto"
)

func txTestHeader() protocol.Header {
	return protocol.Header{Op: protocol.OpTx, ClientID: 101, RequestID: 202, Sequence: 303}
}

func setTxItems(count int) []protocol.BatchItem {
	items := make([]protocol.BatchItem, count)
	for i := range items {
		items[i] = protocol.BatchItem{Op: protocol.OpSet, Key: []byte{byte('a' + i%26)}, Value: []byte("v")}
	}
	return items
}

func TestTXRequestRoundTripPreservesHeaderOrderAndPayload(t *testing.T) {
	t.Parallel()
	request := protocol.Request{
		Header: txTestHeader(),
		BatchItems: []protocol.BatchItem{
			{Op: protocol.OpGet, Key: []byte("binary")},
			{Op: protocol.OpSet, Key: []byte("binary"), Value: []byte{0x00, 0xff, 0x10}},
			{Op: protocol.OpSetNX, Key: []byte("new"), Value: []byte("value"), TTLMs: 250},
			{Op: protocol.OpDel, Key: []byte("old")},
			{Op: protocol.OpTTL, Key: []byte("binary")},
			{Op: protocol.OpExpire, Key: []byte("binary"), TTLMs: 500},
		},
	}
	wire, err := protocol.EncodeRequest(request)
	if err != nil {
		t.Fatalf("EncodeRequest: %v", err)
	}
	decoded, err := protocol.DecodeRequest(wire)
	if err != nil {
		t.Fatalf("DecodeRequest: %v", err)
	}
	if decoded.Header != request.Header {
		t.Fatalf("header = %#v, want %#v", decoded.Header, request.Header)
	}
	if len(decoded.BatchItems) != len(request.BatchItems) {
		t.Fatalf("got %d items, want %d", len(decoded.BatchItems), len(request.BatchItems))
	}
	for i, want := range request.BatchItems {
		got := decoded.BatchItems[i]
		if got.Op != want.Op || !bytes.Equal(got.Key, want.Key) || !bytes.Equal(got.Value, want.Value) || got.TTLMs != want.TTLMs {
			t.Errorf("item[%d] = %#v, want %#v", i, got, want)
		}
	}
	if len(wire) > protocol.MaxPacketSize {
		t.Fatalf("encoded TX packet is %d bytes, max is %d", len(wire), protocol.MaxPacketSize)
	}
}

func TestTXRequestItemCountBoundaries(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		count   int
		wantErr error
	}{
		{count: 0, wantErr: protocol.ErrInvalidArgument},
		{count: 1},
		{count: 16},
		{count: 17, wantErr: protocol.ErrInvalidArgument},
	} {
		t.Run(string(rune('0'+tc.count)), func(t *testing.T) {
			_, err := protocol.EncodeRequest(protocol.Request{Header: txTestHeader(), BatchItems: setTxItems(tc.count)})
			if tc.wantErr != nil {
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("EncodeRequest with %d items error = %v, want %v", tc.count, err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("EncodeRequest with %d items: %v", tc.count, err)
			}
		})
	}
}

func TestTXAllowsOnlySixCommandOperations(t *testing.T) {
	t.Parallel()
	allowed := []protocol.BatchItem{
		{Op: protocol.OpGet, Key: []byte("k")},
		{Op: protocol.OpSet, Key: []byte("k"), Value: []byte("v")},
		{Op: protocol.OpSetNX, Key: []byte("k"), Value: []byte("v")},
		{Op: protocol.OpDel, Key: []byte("k")},
		{Op: protocol.OpTTL, Key: []byte("k")},
		{Op: protocol.OpExpire, Key: []byte("k"), TTLMs: 1},
	}
	for _, item := range allowed {
		if _, err := protocol.EncodeRequest(protocol.Request{Header: txTestHeader(), BatchItems: []protocol.BatchItem{item}}); err != nil {
			t.Errorf("allowed operation %s rejected: %v", item.Op, err)
		}
	}
	for _, op := range []protocol.OpCode{protocol.OpPing, protocol.OpKeys, protocol.OpBatch, protocol.OpTx} {
		_, err := protocol.EncodeRequest(protocol.Request{
			Header: txTestHeader(), BatchItems: []protocol.BatchItem{{Op: op, Key: []byte("k")}},
		})
		if !errors.Is(err, protocol.ErrInvalidArgument) {
			t.Errorf("forbidden operation %s error = %v, want ErrInvalidArgument", op, err)
		}
	}
	_, err := protocol.EncodeRequest(protocol.Request{
		Header: txTestHeader(), BatchItems: []protocol.BatchItem{{Op: protocol.OpCode(99), Key: []byte("k")}},
	})
	if !errors.Is(err, protocol.ErrUnknownOpcode) {
		t.Errorf("unknown operation error = %v, want ErrUnknownOpcode", err)
	}
}

func TestTXRejectsInvalidItemAndOuterFields(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name  string
		item  protocol.BatchItem
		outer protocol.Request
		want  error
	}{
		{name: "empty key", item: protocol.BatchItem{Op: protocol.OpGet}, want: protocol.ErrInvalidArgument},
		{name: "GET value field", item: protocol.BatchItem{Op: protocol.OpGet, Key: []byte("k"), Value: []byte("x")}, want: protocol.ErrInvalidPacket},
		{name: "GET TTL field", item: protocol.BatchItem{Op: protocol.OpGet, Key: []byte("k"), TTLMs: 1}, want: protocol.ErrInvalidPacket},
		{name: "SET TTL overflow", item: protocol.BatchItem{Op: protocol.OpSet, Key: []byte("k"), TTLMs: protocol.MaxTTLMs + 1}, want: protocol.ErrInvalidArgument},
		{name: "EXPIRE zero TTL", item: protocol.BatchItem{Op: protocol.OpExpire, Key: []byte("k")}, want: protocol.ErrInvalidArgument},
		{name: "oversized value", item: protocol.BatchItem{Op: protocol.OpSet, Key: []byte("k"), Value: bytes.Repeat([]byte("x"), protocol.MaxValueLen+1)}, want: protocol.ErrPacketTooLarge},
		{name: "outer key", item: protocol.BatchItem{Op: protocol.OpSet, Key: []byte("k"), Value: []byte("v")}, outer: protocol.Request{Key: []byte("not-allowed")}, want: protocol.ErrInvalidPacket},
		{name: "outer value", item: protocol.BatchItem{Op: protocol.OpSet, Key: []byte("k"), Value: []byte("v")}, outer: protocol.Request{Value: []byte("not-allowed")}, want: protocol.ErrInvalidPacket},
		{name: "outer TTL", item: protocol.BatchItem{Op: protocol.OpSet, Key: []byte("k"), Value: []byte("v")}, outer: protocol.Request{TTLMs: 1}, want: protocol.ErrInvalidPacket},
		{name: "outer pattern", item: protocol.BatchItem{Op: protocol.OpSet, Key: []byte("k"), Value: []byte("v")}, outer: protocol.Request{Pattern: "*"}, want: protocol.ErrInvalidPacket},
		{name: "outer cursor", item: protocol.BatchItem{Op: protocol.OpSet, Key: []byte("k"), Value: []byte("v")}, outer: protocol.Request{Cursor: 1}, want: protocol.ErrInvalidPacket},
		{name: "outer limit", item: protocol.BatchItem{Op: protocol.OpSet, Key: []byte("k"), Value: []byte("v")}, outer: protocol.Request{Limit: 1}, want: protocol.ErrInvalidPacket},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req := protocol.Request{Header: txTestHeader(), BatchItems: []protocol.BatchItem{tc.item}}
			req.Key = tc.outer.Key
			req.Value = tc.outer.Value
			req.TTLMs = tc.outer.TTLMs
			req.Pattern = tc.outer.Pattern
			req.Cursor = tc.outer.Cursor
			req.Limit = tc.outer.Limit
			_, err := protocol.EncodeRequest(req)
			if !errors.Is(err, tc.want) {
				t.Fatalf("EncodeRequest error = %v, want %v", err, tc.want)
			}
		})
	}
}

func TestTXRejectsRequestWhoseMaximumGETResponseExceedsDatagram(t *testing.T) {
	t.Parallel()
	items := []protocol.BatchItem{
		{Op: protocol.OpGet, Key: []byte("first")},
		{Op: protocol.OpGet, Key: []byte("second")},
	}
	_, err := protocol.EncodeRequest(protocol.Request{Header: txTestHeader(), BatchItems: items})
	if !errors.Is(err, protocol.ErrPacketTooLarge) {
		t.Fatalf("EncodeRequest error = %v, want ErrPacketTooLarge for maximum reply > %d bytes", err, protocol.MaxPacketSize)
	}
}

func TestTXResponseRoundTripPreservesCorrelationAndPositionResults(t *testing.T) {
	t.Parallel()
	response := protocol.Response{
		Header: txTestHeader(), Status: protocol.StatusOK,
		BatchResults: []protocol.BatchResult{
			{Op: protocol.OpGet, Status: protocol.StatusNotFound},
			{Op: protocol.OpSet, Status: protocol.StatusOK},
			{Op: protocol.OpSetNX, Status: protocol.StatusNotSet},
			{Op: protocol.OpDel, Status: protocol.StatusOK, Deleted: 0},
			{Op: protocol.OpTTL, Status: protocol.StatusOK, TTLMs: -1},
			{Op: protocol.OpExpire, Status: protocol.StatusNotFound},
		},
	}
	wire, err := protocol.EncodeResponse(response)
	if err != nil {
		t.Fatalf("EncodeResponse: %v", err)
	}
	decoded, err := protocol.DecodeResponse(wire)
	if err != nil {
		t.Fatalf("DecodeResponse: %v", err)
	}
	if decoded.Header != response.Header || decoded.Status != protocol.StatusOK {
		t.Fatalf("decoded envelope = %#v, want header %#v and OK", decoded, response.Header)
	}
	if len(decoded.BatchResults) != len(response.BatchResults) {
		t.Fatalf("got %d results, want %d", len(decoded.BatchResults), len(response.BatchResults))
	}
	for i, want := range response.BatchResults {
		got := decoded.BatchResults[i]
		if got.Op != want.Op || got.Status != want.Status || got.TTLMs != want.TTLMs || got.Deleted != want.Deleted || !bytes.Equal(got.Value, want.Value) {
			t.Errorf("result[%d] = %#v, want %#v", i, got, want)
		}
	}
}

func TestTXResponseRejectsInvalidCorrelationData(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		results []protocol.BatchResult
	}{
		{name: "no results"},
		{name: "unknown operation", results: []protocol.BatchResult{{Op: protocol.OpCode(99), Status: protocol.StatusOK}}},
		{name: "forbidden operation", results: []protocol.BatchResult{{Op: protocol.OpKeys, Status: protocol.StatusOK}}},
		{name: "too many results", results: func() []protocol.BatchResult {
			results := make([]protocol.BatchResult, 17)
			for i := range results {
				results[i] = protocol.BatchResult{Op: protocol.OpSet, Status: protocol.StatusOK}
			}
			return results
		}()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := protocol.EncodeResponse(protocol.Response{Header: txTestHeader(), Status: protocol.StatusOK, BatchResults: tc.results})
			if err == nil {
				t.Fatal("EncodeResponse unexpectedly accepted invalid TX result list")
			}
		})
	}
}

func TestTXResponseRejectsFieldsOutsideResultList(t *testing.T) {
	t.Parallel()
	base := protocol.Response{
		Header: txTestHeader(), Status: protocol.StatusOK,
		BatchResults: []protocol.BatchResult{{Op: protocol.OpGet, Status: protocol.StatusNotFound}},
	}
	tests := []struct {
		name   string
		mutate func(*protocol.Response)
	}{
		{name: "value", mutate: func(r *protocol.Response) { r.Value = []byte("unexpected") }},
		{name: "TTL", mutate: func(r *protocol.Response) { r.TTLMs = 1 }},
		{name: "deleted", mutate: func(r *protocol.Response) { r.Deleted = 1 }},
		{name: "keys", mutate: func(r *protocol.Response) { r.Keys = []string{"k"} }},
		{name: "message", mutate: func(r *protocol.Response) { r.Message = "unexpected" }},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			resp := base
			resp.BatchResults = append([]protocol.BatchResult(nil), base.BatchResults...)
			tc.mutate(&resp)
			if _, err := protocol.EncodeResponse(resp); err == nil {
				t.Fatal("EncodeResponse unexpectedly accepted fields outside TX result list")
			}
		})
	}
}

func TestTXFailureResponseRoundTripPreservesHeader(t *testing.T) {
	t.Parallel()
	want := protocol.Response{
		Header: txTestHeader(), Status: protocol.StatusInvalidArgument,
		Message: protocol.StatusInvalidArgument.String(),
	}
	wire, err := protocol.EncodeResponse(want)
	if err != nil {
		t.Fatalf("EncodeResponse: %v", err)
	}
	got, err := protocol.DecodeResponse(wire)
	if err != nil {
		t.Fatalf("DecodeResponse: %v", err)
	}
	if got.Header != want.Header || got.Status != want.Status || got.Message != want.Message || len(got.BatchResults) != 0 {
		t.Fatalf("decoded TX failure = %#v, want %#v", got, want)
	}
}

func TestTXDecodeRejectsUnknownWireOperationAndStatus(t *testing.T) {
	t.Parallel()
	unknownOperation := &pb.Packet{
		Version: protocol.ProtocolVersion, ClientId: 1, RequestId: 2, Sequence: 3,
		Op:   pb.Operation_OPERATION_TX,
		Body: &pb.Packet_Request{Request: &pb.Request{BatchItems: []*pb.BatchItem{{Op: pb.Operation(99), Key: []byte("k")}}}},
	}
	wire, err := proto.Marshal(unknownOperation)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := protocol.DecodeRequest(wire); !errors.Is(err, protocol.ErrUnknownOpcode) {
		t.Fatalf("DecodeRequest unknown op error = %v, want ErrUnknownOpcode", err)
	}

	unknownStatus := &pb.Packet{
		Version: protocol.ProtocolVersion, ClientId: 1, RequestId: 2, Sequence: 3,
		Op:   pb.Operation_OPERATION_TX,
		Body: &pb.Packet_Response{Response: &pb.Response{Status: pb.Status_STATUS_OK, BatchResults: []*pb.BatchResult{{Op: pb.Operation_OPERATION_GET, Status: pb.Status(99)}}}},
	}
	wire, err = proto.Marshal(unknownStatus)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := protocol.DecodeResponse(wire); err == nil {
		t.Fatal("DecodeResponse unexpectedly accepted unknown nested status")
	}
}

func TestTXRequestAndResponseCodecDoNotAliasBuffers(t *testing.T) {
	t.Parallel()
	input := []byte{0x00, 0xff, 0x01}
	wire, err := protocol.EncodeRequest(protocol.Request{Header: txTestHeader(), BatchItems: []protocol.BatchItem{{Op: protocol.OpSet, Key: []byte("k"), Value: input}}})
	if err != nil {
		t.Fatal(err)
	}
	input[0] = 0x7f
	decoded, err := protocol.DecodeRequest(wire)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(decoded.BatchItems[0].Value, []byte{0x00, 0xff, 0x01}) {
		t.Fatalf("decoded request aliases caller buffer: %v", decoded.BatchItems[0].Value)
	}

	responseValue := []byte{0x00, 0xfe}
	responseWire, err := protocol.EncodeResponse(protocol.Response{Header: txTestHeader(), Status: protocol.StatusOK, BatchResults: []protocol.BatchResult{{Op: protocol.OpGet, Status: protocol.StatusOK, Value: responseValue}}})
	if err != nil {
		t.Fatal(err)
	}
	responseValue[0] = 0x7f
	response, err := protocol.DecodeResponse(responseWire)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(response.BatchResults[0].Value, []byte{0x00, 0xfe}) {
		t.Fatalf("decoded response aliases caller buffer: %v", response.BatchResults[0].Value)
	}
}

func FuzzDecodeTXRequest(f *testing.F) {
	valid, err := protocol.EncodeRequest(protocol.Request{Header: txTestHeader(), BatchItems: []protocol.BatchItem{{Op: protocol.OpSet, Key: []byte("k"), Value: []byte("v")}}})
	if err != nil {
		f.Fatal(err)
	}
	f.Add(valid)
	f.Add(valid[:len(valid)-1])
	f.Add([]byte{})
	f.Add([]byte{0xff})
	f.Add(bytes.Repeat([]byte{0}, protocol.MaxPacketSize+1))
	f.Fuzz(func(t *testing.T, data []byte) {
		req, err := protocol.DecodeRequest(data)
		if err == nil && req.Header.Op == protocol.OpTx {
			if len(req.BatchItems) == 0 || len(req.BatchItems) > 16 {
				t.Fatalf("decoded TX has invalid item count %d", len(req.BatchItems))
			}
		}
	})
}

func FuzzDecodeTXResponse(f *testing.F) {
	valid, err := protocol.EncodeResponse(protocol.Response{Header: txTestHeader(), Status: protocol.StatusOK, BatchResults: []protocol.BatchResult{{Op: protocol.OpGet, Status: protocol.StatusNotFound}}})
	if err != nil {
		f.Fatal(err)
	}
	f.Add(valid)
	f.Add(valid[:len(valid)-1])
	f.Add([]byte{})
	f.Add([]byte{0xff})
	f.Add(bytes.Repeat([]byte{0}, protocol.MaxPacketSize+1))
	f.Fuzz(func(t *testing.T, data []byte) {
		resp, err := protocol.DecodeResponse(data)
		if err == nil && resp.Header.Op == protocol.OpTx {
			if len(resp.BatchResults) == 0 || len(resp.BatchResults) > 16 {
				t.Fatalf("decoded TX response has invalid result count %d", len(resp.BatchResults))
			}
		}
	})
}

func TestTXKeyValueTTLAndDatagramSizeBoundaries(t *testing.T) {
	t.Parallel()
	maxKey := bytes.Repeat([]byte("k"), protocol.MaxKeyLen)
	maxValue := bytes.Repeat([]byte("v"), protocol.MaxValueLen)
	if _, err := protocol.EncodeRequest(protocol.Request{Header: txTestHeader(), BatchItems: []protocol.BatchItem{{Op: protocol.OpSet, Key: maxKey, Value: maxValue, TTLMs: protocol.MaxTTLMs}}}); err != nil {
		t.Fatalf("maximum legal key/value/TTL rejected: %v", err)
	}
	if _, err := protocol.EncodeRequest(protocol.Request{Header: txTestHeader(), BatchItems: []protocol.BatchItem{{Op: protocol.OpSet, Key: append(maxKey, 'x'), Value: []byte("v")}}}); !errors.Is(err, protocol.ErrPacketTooLarge) {
		t.Fatalf("key length MaxKeyLen+1 error = %v, want ErrPacketTooLarge", err)
	}
	if _, err := protocol.EncodeRequest(protocol.Request{Header: txTestHeader(), BatchItems: []protocol.BatchItem{{Op: protocol.OpSet, Key: []byte("k"), Value: append(maxValue, 'x')}}}); !errors.Is(err, protocol.ErrPacketTooLarge) {
		t.Fatalf("value length MaxValueLen+1 error = %v, want ErrPacketTooLarge", err)
	}
	if _, err := protocol.EncodeRequest(protocol.Request{Header: txTestHeader(), BatchItems: []protocol.BatchItem{{Op: protocol.OpSet, Key: []byte("k"), TTLMs: protocol.MaxTTLMs + 1}}}); !errors.Is(err, protocol.ErrInvalidArgument) {
		t.Fatalf("TTL MaxTTLMs+1 error = %v, want ErrInvalidArgument", err)
	}

	// Find the largest second SET value that fits after a maximum-sized first
	// SET. This exercises the actual protobuf framing at the 1400-byte boundary
	// without depending on hard-coded protobuf overhead constants.
	build := func(secondValueLen int) ([]byte, error) {
		return protocol.EncodeRequest(protocol.Request{
			Header: txTestHeader(),
			BatchItems: []protocol.BatchItem{
				{Op: protocol.OpSet, Key: []byte("boundary:1"), Value: maxValue},
				{Op: protocol.OpSet, Key: []byte("boundary:2"), Value: bytes.Repeat([]byte("x"), secondValueLen)},
			},
		})
	}
	low, high := 0, protocol.MaxValueLen
	var largest []byte
	for low <= high {
		mid := low + (high-low)/2
		wire, err := build(mid)
		if err == nil {
			largest = wire
			low = mid + 1
		} else if errors.Is(err, protocol.ErrPacketTooLarge) {
			high = mid - 1
		} else {
			t.Fatalf("unexpected error while finding datagram boundary: %v", err)
		}
	}
	if len(largest) == 0 || len(largest) > protocol.MaxPacketSize {
		t.Fatalf("largest accepted packet length = %d, want 1..%d", len(largest), protocol.MaxPacketSize)
	}
	if _, err := build(high + 1); !errors.Is(err, protocol.ErrPacketTooLarge) {
		t.Fatalf("one byte beyond fitting request error = %v, want ErrPacketTooLarge", err)
	}
}
