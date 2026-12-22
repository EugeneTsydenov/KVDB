package handler_test

import (
	"errors"
	"reflect"
	"testing"
	"time"

	"kvdb/internal/handler"
	"kvdb/internal/protocol"
	"kvdb/internal/storage"
)

func TestHandleBatchPreservesOrderAndContinuesAfterErrors(t *testing.T) {
	store := &fakeStore{getErr: storage.ErrEntryNotFound, setErr: storage.ErrTTLInvalid, del: true}
	h, err := handler.New(store)
	if err != nil {
		t.Fatal(err)
	}
	resp := h.Handle(requestPacket(protocol.OpBatch, protocol.Request{BatchItems: []protocol.BatchItem{
		{Op: protocol.OpGet, Key: []byte("missing")},
		{Op: protocol.OpSet, Key: []byte("set"), Value: []byte("v"), TTLMs: 12},
		{Op: protocol.OpDel, Key: []byte("delete")},
	}}))
	if resp.Status != protocol.StatusOK || len(resp.BatchResults) != 3 {
		t.Fatalf("BATCH: %+v", resp)
	}
	wantCalls := []storeCall{{name: "Get", key: "missing"}, {name: "Set", key: "set", value: []byte("v"), ttl: 12 * time.Millisecond}, {name: "Del", key: "delete"}}
	if !reflect.DeepEqual(store.calls, wantCalls) {
		t.Fatalf("calls = %+v, want %+v", store.calls, wantCalls)
	}
	want := []protocol.BatchResult{{Op: protocol.OpGet, Status: protocol.StatusNotFound}, {Op: protocol.OpSet, Status: protocol.StatusInvalidArgument, Message: protocol.StatusInvalidArgument.String()}, {Op: protocol.OpDel, Status: protocol.StatusOK, Deleted: 1}}
	if !reflect.DeepEqual(resp.BatchResults, want) {
		t.Fatalf("results = %+v, want %+v", resp.BatchResults, want)
	}
}

type transactionStore struct {
	fakeStore
	execute func([]storage.TxOperation) ([]storage.TxRes, error)
}

func (s *transactionStore) ExecuteTx(ops []storage.TxOperation) ([]storage.TxRes, error) {
	return s.execute(ops)
}

func TestHandlerExecuteTransactionMapsWholeQueue(t *testing.T) {
	wantOps := []storage.TxOperation{
		{Op: storage.TxSet, Key: "k", Value: storage.NewStringValue([]byte{0, 255}), TTL: 5 * time.Millisecond},
		{Op: storage.TxGet, Key: "k"}, {Op: storage.TxSetNX, Key: "k"}, {Op: storage.TxDel, Key: "k"},
		{Op: storage.TxTTL, Key: "persistent"}, {Op: storage.TxTTL, Key: "expiring"},
		{Op: storage.TxExpire, Key: "missing", TTL: time.Millisecond},
	}
	calls := 0
	store := &transactionStore{execute: func(ops []storage.TxOperation) ([]storage.TxRes, error) {
		calls++
		if !reflect.DeepEqual(ops, wantOps) {
			t.Fatalf("storage ops = %+v, want %+v", ops, wantOps)
		}
		return []storage.TxRes{{}, {Value: storage.NewStringValue([]byte{0, 255})}, {Created: false}, {Deleted: 1}, {Err: storage.ErrKeyNoTTL}, {TTL: 3 * time.Millisecond}, {Err: storage.ErrEntryNotFound}}, nil
	}}
	h, err := handler.New(store)
	if err != nil {
		t.Fatal(err)
	}
	queue := []protocol.Packet{
		requestPacket(protocol.OpSet, protocol.Request{Key: []byte("k"), Value: []byte{0, 255}, TTLMs: 5}),
		requestPacket(protocol.OpGet, protocol.Request{Key: []byte("k")}),
		requestPacket(protocol.OpSetNX, protocol.Request{Key: []byte("k")}),
		requestPacket(protocol.OpDel, protocol.Request{Key: []byte("k")}),
		requestPacket(protocol.OpTTL, protocol.Request{Key: []byte("persistent")}),
		requestPacket(protocol.OpTTL, protocol.Request{Key: []byte("expiring")}),
		requestPacket(protocol.OpExpire, protocol.Request{Key: []byte("missing"), TTLMs: 1}),
	}
	want := []protocol.BatchResult{
		{Op: protocol.OpSet, Status: protocol.StatusOK}, {Op: protocol.OpGet, Status: protocol.StatusOK, Value: []byte{0, 255}},
		{Op: protocol.OpSetNX, Status: protocol.StatusNotSet}, {Op: protocol.OpDel, Status: protocol.StatusOK, Deleted: 1},
		{Op: protocol.OpTTL, Status: protocol.StatusOK, TTLMs: -1}, {Op: protocol.OpTTL, Status: protocol.StatusOK, TTLMs: 3},
		{Op: protocol.OpExpire, Status: protocol.StatusNotFound},
	}
	resp := h.ExecuteTransaction(queue)
	if calls != 1 || len(store.calls) != 0 || resp.Status != protocol.StatusOK || !reflect.DeepEqual(resp.BatchResults, want) {
		t.Fatalf("response %+v, ExecuteTx calls %d, ordinary calls %+v", resp, calls, store.calls)
	}
}

func TestHandlerExecuteTransactionErrors(t *testing.T) {
	valid := requestPacket(protocol.OpSet, protocol.Request{Key: []byte("k")})
	for _, tc := range []struct {
		name       string
		queue      []protocol.Packet
		executeErr error
		wantCalls  int
		wantStatus protocol.Status
	}{
		{"empty", nil, nil, 1, protocol.StatusOK},
		{"malformed late packet", []protocol.Packet{valid, {Op: protocol.OpGet}}, nil, 0, protocol.StatusBadRequest},
		{"forbidden late packet", []protocol.Packet{valid, requestPacket(protocol.OpPing, protocol.Request{})}, nil, 0, protocol.StatusInvalidArgument},
		{"invalid storage TTL", []protocol.Packet{valid}, storage.ErrTTLInvalid, 1, protocol.StatusInvalidArgument},
		{"unexpected storage error", []protocol.Packet{valid}, errors.New("failure"), 1, protocol.StatusInternalError},
		{"missing result", []protocol.Packet{valid}, nil, 1, protocol.StatusInternalError},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			store := &transactionStore{execute: func(ops []storage.TxOperation) ([]storage.TxRes, error) {
				calls++
				if len(ops) != len(tc.queue) {
					t.Fatalf("unexpected ops: %+v", ops)
				}
				return nil, tc.executeErr
			}}
			h, err := handler.New(store)
			if err != nil {
				t.Fatal(err)
			}
			resp := h.ExecuteTransaction(tc.queue)
			if calls != tc.wantCalls || resp.Status != tc.wantStatus || len(resp.BatchResults) != 0 {
				t.Fatalf("response %+v, ExecuteTx calls %d", resp, calls)
			}
		})
	}
}
