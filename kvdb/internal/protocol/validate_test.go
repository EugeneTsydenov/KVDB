package protocol

import (
	"errors"
	"math"
	"strings"
	"testing"
	"time"

	"kvdb/internal/protocol/pb"
)

func TestValidateRequestLimitsAndArguments(t *testing.T) {
	key := []byte{0, 255}
	ttl := uint64(math.MaxInt64 / int64(time.Millisecond))
	item := &pb.BatchItem{Op: OpGet.ToPbOperation(), Key: key}
	batch := func(count int) *pb.Request {
		items := make([]*pb.BatchItem, count)
		for i := range items {
			items[i] = item
		}
		return &pb.Request{BatchItems: items}
	}
	for _, tc := range []struct {
		name string
		op   OpCode
		req  *pb.Request
		want error
	}{
		{"nil request", OpGet, nil, ErrBadRequest},
		{"unknown operation", OpUnspecified, &pb.Request{}, ErrUnknownOpcode},
		{"binary key", OpGet, &pb.Request{Key: key}, nil},
		{"maximum key", OpGet, &pb.Request{Key: make([]byte, 256)}, nil},
		{"oversize key", OpDel, &pb.Request{Key: make([]byte, 257)}, ErrTooLarge},
		{"missing key", OpTTL, &pb.Request{}, ErrInvalidArgument},
		{"GET cannot write", OpGet, &pb.Request{Key: key, Value: []byte("x")}, ErrInvalidArgument},
		{"DEL cannot set TTL", OpDel, &pb.Request{Key: key, TtlMs: 1}, ErrInvalidArgument},
		{"TTL cannot take pattern", OpTTL, &pb.Request{Key: key, Pattern: "x"}, ErrInvalidArgument},
		{"SET empty value and no TTL", OpSet, &pb.Request{Key: key}, nil},
		{"SET maximum value and TTL", OpSet, &pb.Request{Key: key, Value: make([]byte, 1024), TtlMs: ttl}, nil},
		{"SETNX oversize value", OpSetNX, &pb.Request{Key: key, Value: make([]byte, 1025)}, ErrTooLarge},
		{"SETNX overflowing TTL", OpSetNX, &pb.Request{Key: key, TtlMs: ttl + 1}, ErrInvalidArgument},
		{"EXPIRE maximum TTL", OpExpire, &pb.Request{Key: key, TtlMs: ttl}, nil},
		{"EXPIRE overflowing TTL", OpExpire, &pb.Request{Key: key, TtlMs: math.MaxUint64}, ErrInvalidArgument},
		{"EXPIRE requires TTL", OpExpire, &pb.Request{Key: key}, ErrInvalidArgument},
		{"EXPIRE cannot write", OpExpire, &pb.Request{Key: key, TtlMs: 1, Value: []byte("x")}, ErrInvalidArgument},
		{"empty pattern", OpKeys, &pb.Request{}, nil},
		{"maximum pattern bytes", OpKeys, &pb.Request{Pattern: strings.Repeat("я", 128)}, nil},
		{"oversize pattern bytes", OpKeys, &pb.Request{Pattern: strings.Repeat("я", 129)}, ErrTooLarge},
		{"invalid regex", OpKeys, &pb.Request{Pattern: "["}, ErrInvalidArgument},
		{"cursor is unsupported", OpKeys, &pb.Request{Cursor: 1}, ErrInvalidArgument},
		{"limit is unsupported", OpKeys, &pb.Request{Limit: 1}, ErrInvalidArgument},
		{"empty batch", OpBatch, batch(0), ErrInvalidArgument},
		{"maximum batch", OpBatch, batch(1024), nil},
		{"oversize batch", OpBatch, batch(1025), ErrTooLarge},
		{"nil item", OpBatch, &pb.Request{BatchItems: []*pb.BatchItem{item, nil}}, ErrInvalidArgument},
		{"invalid late item", OpBatch, &pb.Request{BatchItems: []*pb.BatchItem{item, {Op: OpExpire.ToPbOperation(), Key: key}}}, ErrInvalidArgument},
		{"nested BATCH", OpBatch, &pb.Request{BatchItems: []*pb.BatchItem{{Op: OpBatch.ToPbOperation()}}}, ErrUnknownOpcode},
		{"extra outer argument", OpBatch, &pb.Request{Key: key, BatchItems: []*pb.BatchItem{item}}, ErrInvalidArgument},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := ValidateRequest(tc.op, tc.req); !errors.Is(err, tc.want) {
				t.Fatalf("got %v, want %v", err, tc.want)
			}
		})
	}
	for _, op := range []OpCode{OpPing, OpMulti, OpExec, OpDiscard} {
		t.Run(op.String(), func(t *testing.T) {
			if err := ValidateRequest(op, &pb.Request{}); err != nil {
				t.Fatal(err)
			}
			for _, req := range []*pb.Request{{Key: key}, {Value: key}, {TtlMs: 1}, {Pattern: "x"}, {Cursor: 1}, {Limit: 1}, {BatchItems: []*pb.BatchItem{item}}} {
				if err := ValidateRequest(op, req); !errors.Is(err, ErrInvalidArgument) {
					t.Errorf("%v accepts extra fields: %v", op, req)
				}
			}
		})
	}
}

func TestValidateResponseResults(t *testing.T) {
	ok := StatusOK.ToPbStatus()
	result := &pb.BatchResult{Op: OpGet.ToPbOperation(), Status: ok}
	for _, tc := range []struct {
		name string
		op   OpCode
		resp *pb.Response
		want error
	}{
		{"nil", OpGet, nil, ErrBadRequest},
		{"unknown operation", OpUnspecified, &pb.Response{Status: ok}, ErrUnknownOpcode},
		{"missing status", OpGet, &pb.Response{}, ErrInvalidArgument},
		{"unknown status", OpGet, &pb.Response{Status: pb.Status(999)}, ErrInvalidArgument},
		{"empty GET value", OpGet, &pb.Response{Status: ok}, nil},
		{"operation failure", OpGet, &pb.Response{Status: StatusNotFound.ToPbStatus()}, nil},
		{"queued", OpSet, &pb.Response{Status: StatusQueued.ToPbStatus()}, nil},
		{"missing DEL key", OpDel, &pb.Response{Status: ok}, nil},
		{"one deletion", OpDel, &pb.Response{Status: ok, Deleted: 1}, nil},
		{"invalid deletion count", OpDel, &pb.Response{Status: ok, Deleted: 2}, ErrInvalidArgument},
		{"persistent TTL", OpTTL, &pb.Response{Status: ok, TtlMs: -1}, nil},
		{"invalid TTL", OpTTL, &pb.Response{Status: ok, TtlMs: -2}, ErrInvalidArgument},
		{"empty BATCH", OpBatch, &pb.Response{Status: ok}, ErrInvalidArgument},
		{"empty EXEC", OpExec, &pb.Response{Status: ok}, nil},
		{"batch result", OpBatch, &pb.Response{Status: ok, BatchResults: []*pb.BatchResult{result}}, nil},
		{"transaction aborted", OpExec, &pb.Response{Status: StatusExecAbort.ToPbStatus()}, nil},
		{"aborted with results", OpExec, &pb.Response{Status: StatusExecAbort.ToPbStatus(), BatchResults: []*pb.BatchResult{result}}, ErrInvalidArgument},
		{"unexpected results", OpGet, &pb.Response{Status: ok, BatchResults: []*pb.BatchResult{result}}, ErrInvalidArgument},
		{"nil result", OpExec, &pb.Response{Status: ok, BatchResults: []*pb.BatchResult{nil}}, ErrInvalidArgument},
		{"unsupported child operation", OpExec, &pb.Response{Status: ok, BatchResults: []*pb.BatchResult{{Status: ok, Op: OpPing.ToPbOperation()}}}, ErrInvalidArgument},
		{"unknown child status", OpBatch, &pb.Response{Status: ok, BatchResults: []*pb.BatchResult{{Status: pb.Status(999), Op: OpGet.ToPbOperation()}}}, ErrInvalidArgument},
		{"invalid child DEL", OpExec, &pb.Response{Status: ok, BatchResults: []*pb.BatchResult{{Status: ok, Op: OpDel.ToPbOperation(), Deleted: 2}}}, ErrInvalidArgument},
		{"invalid child TTL", OpBatch, &pb.Response{Status: ok, BatchResults: []*pb.BatchResult{{Status: ok, Op: OpTTL.ToPbOperation(), TtlMs: -2}}}, ErrInvalidArgument},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := ValidateResponse(tc.op, tc.resp); !errors.Is(err, tc.want) {
				t.Fatalf("got %v, want %v", err, tc.want)
			}
		})
	}
}
