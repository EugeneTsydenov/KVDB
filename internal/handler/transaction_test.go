package handler_test

import (
	"errors"
	"fmt"
	"reflect"
	"sync"
	"testing"
	"time"

	"kvdb/internal/handler"
	"kvdb/internal/protocol"
	"kvdb/internal/storage"
)

type transactionStoreStub struct {
	calls   int
	ops     []storage.TxOperation
	results []storage.TxResult
	err     error
}

func (*transactionStoreStub) Get(string) (storage.Value, error)              { return storage.Value{}, nil }
func (*transactionStoreStub) Set(string, storage.Value, time.Duration) error { return nil }
func (*transactionStoreStub) SetNX(string, storage.Value, time.Duration) (bool, error) {
	return false, nil
}
func (*transactionStoreStub) Del(string) bool                    { return false }
func (*transactionStoreStub) TTL(string) (time.Duration, error)  { return 0, nil }
func (*transactionStoreStub) Expire(string, time.Duration) error { return nil }
func (*transactionStoreStub) Keys(string) ([]string, error)      { return nil, nil }

func (s *transactionStoreStub) ExecuteTransaction(ops []storage.TxOperation) ([]storage.TxResult, error) {
	s.calls++
	s.ops = append([]storage.TxOperation(nil), ops...)
	return append([]storage.TxResult(nil), s.results...), s.err
}

func TestHandlerTXExecutesOneStorageTransactionAndMapsResultsByPosition(t *testing.T) {
	t.Parallel()
	stub := &transactionStoreStub{results: []storage.TxResult{
		{Value: storage.NewStringValue([]byte("loaded"))},
		{Err: storage.ErrEntryNotFound},
		{Created: true},
		{},
		{Deleted: 1},
		{Deleted: 0},
		{Err: storage.ErrKeyNoTTL},
		{TTL: 250 * time.Millisecond},
		{Err: storage.ErrEntryNotFound},
	}}
	h, err := handler.New(stub)
	if err != nil {
		t.Fatal(err)
	}
	header := protocol.Header{Op: protocol.OpTx, ClientID: 11, RequestID: 12, Sequence: 13}
	req := protocol.Request{
		Header: header,
		BatchItems: []protocol.BatchItem{
			{Op: protocol.OpGet, Key: []byte("loaded")},
			{Op: protocol.OpGet, Key: []byte("missing")},
			{Op: protocol.OpSetNX, Key: []byte("new"), Value: []byte("v")},
			{Op: protocol.OpSetNX, Key: []byte("existing"), Value: []byte("v")},
			{Op: protocol.OpDel, Key: []byte("deleted")},
			{Op: protocol.OpDel, Key: []byte("missing")},
			{Op: protocol.OpTTL, Key: []byte("permanent")},
			{Op: protocol.OpTTL, Key: []byte("expires")},
			{Op: protocol.OpExpire, Key: []byte("absent"), TTLMs: 10},
		},
	}
	resp := h.Handle(req)
	if stub.calls != 1 {
		t.Fatalf("ExecuteTransaction called %d times, want exactly once", stub.calls)
	}
	if resp.Header != header || resp.Status != protocol.StatusOK {
		t.Fatalf("response envelope = %#v", resp)
	}
	if len(resp.BatchResults) != len(req.BatchItems) {
		t.Fatalf("got %d results for %d operations", len(resp.BatchResults), len(req.BatchItems))
	}
	wantOps := []storage.TxOperation{
		{Op: storage.TxGet, Key: "loaded"},
		{Op: storage.TxGet, Key: "missing"},
		{Op: storage.TxSetNX, Key: "new", Value: storage.NewStringValue([]byte("v"))},
		{Op: storage.TxSetNX, Key: "existing", Value: storage.NewStringValue([]byte("v"))},
		{Op: storage.TxDel, Key: "deleted"},
		{Op: storage.TxDel, Key: "missing"},
		{Op: storage.TxTTL, Key: "permanent"},
		{Op: storage.TxTTL, Key: "expires"},
		{Op: storage.TxExpire, Key: "absent", TTL: 10 * time.Millisecond},
	}
	if !reflect.DeepEqual(stub.ops, wantOps) {
		t.Fatalf("storage operations = %#v, want %#v", stub.ops, wantOps)
	}
	wantStatuses := []protocol.Status{
		protocol.StatusOK, protocol.StatusNotFound, protocol.StatusOK,
		protocol.StatusNotSet, protocol.StatusOK, protocol.StatusOK,
		protocol.StatusOK, protocol.StatusOK, protocol.StatusNotFound,
	}
	for i, want := range wantStatuses {
		if resp.BatchResults[i].Op != req.BatchItems[i].Op || resp.BatchResults[i].Status != want {
			t.Errorf("result[%d] = %#v, want op %s status %s", i, resp.BatchResults[i], req.BatchItems[i].Op, want)
		}
	}
	if string(resp.BatchResults[0].Value) != "loaded" {
		t.Errorf("GET value = %q, want loaded", resp.BatchResults[0].Value)
	}
	if resp.BatchResults[4].Deleted != 1 || resp.BatchResults[5].Deleted != 0 {
		t.Errorf("DEL deleted counts = %d and %d, want 1 and 0", resp.BatchResults[4].Deleted, resp.BatchResults[5].Deleted)
	}
	if resp.BatchResults[6].TTLMs != -1 || resp.BatchResults[7].TTLMs != 250 {
		t.Errorf("TTL values = %d and %d, want -1 and 250ms", resp.BatchResults[6].TTLMs, resp.BatchResults[7].TTLMs)
	}
}

func TestHandlerTXMapsStorageAndInvalidResultErrors(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name       string
		storeError error
		results    []storage.TxResult
		wantStatus protocol.Status
	}{
		{name: "argument error", storeError: storage.ErrInvalidTxArguments, wantStatus: protocol.StatusInvalidArgument},
		{name: "TTL error", storeError: storage.ErrTTLInvalid, wantStatus: protocol.StatusInvalidArgument},
		{name: "unexpected storage error", storeError: errors.New("storage unavailable"), wantStatus: protocol.StatusInternalError},
		{name: "wrong result count", results: nil, wantStatus: protocol.StatusInternalError},
		{name: "unexpected operation error", results: []storage.TxResult{{Err: errors.New("unexpected")}}, wantStatus: protocol.StatusInternalError},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stub := &transactionStoreStub{err: tc.storeError, results: tc.results}
			h, err := handler.New(stub)
			if err != nil {
				t.Fatal(err)
			}
			resp := h.Handle(protocol.Request{Header: protocol.Header{Op: protocol.OpTx, ClientID: 1, RequestID: 2, Sequence: 3}, BatchItems: []protocol.BatchItem{{Op: protocol.OpGet, Key: []byte("k")}}})
			if resp.Status != tc.wantStatus || len(resp.BatchResults) != 0 || resp.Message == "" {
				t.Fatalf("response = %#v, want failure status %s without result list", resp, tc.wantStatus)
			}
			if stub.calls != 1 {
				t.Fatalf("ExecuteTransaction calls = %d, want 1", stub.calls)
			}
		})
	}
}

func TestHandlerTXRejectsUnsupportedOpBeforeStorageCall(t *testing.T) {
	t.Parallel()
	stub := &transactionStoreStub{}
	h, err := handler.New(stub)
	if err != nil {
		t.Fatal(err)
	}
	resp := h.Handle(protocol.Request{
		Header:     protocol.Header{Op: protocol.OpTx, ClientID: 1, RequestID: 2, Sequence: 3},
		BatchItems: []protocol.BatchItem{{Op: protocol.OpSet, Key: []byte("k"), Value: []byte("v")}, {Op: protocol.OpKeys}},
	})
	if resp.Status != protocol.StatusInvalidArgument || resp.Message == "" {
		t.Fatalf("response = %#v, want INVALID_ARGUMENT", resp)
	}
	if stub.calls != 0 {
		t.Fatalf("unsupported TX called storage %d times, want 0", stub.calls)
	}
}

func TestTXIsAtomicWhileBatchRemainsNonAtomic(t *testing.T) {
	t.Parallel()
	store := storage.NewMemoryStore()
	h, err := handler.New(store)
	if err != nil {
		t.Fatal(err)
	}
	header := protocol.Header{Op: protocol.OpBatch, ClientID: 1, RequestID: 2, Sequence: 3}
	batch := h.Handle(protocol.Request{
		Header: header,
		BatchItems: []protocol.BatchItem{
			{Op: protocol.OpSet, Key: []byte("batch-prefix"), Value: []byte("committed")},
			{Op: protocol.OpExpire, Key: []byte("absent"), TTLMs: 0},
		},
	})
	if batch.Status != protocol.StatusOK || len(batch.BatchResults) != 2 || batch.BatchResults[1].Status != protocol.StatusInvalidArgument {
		t.Fatalf("BATCH response = %#v", batch)
	}
	if got, err := store.Get("batch-prefix"); err != nil || string(got.Data) != "committed" {
		t.Fatalf("BATCH prefix was not committed: (%q, %v)", got.Data, err)
	}

	header.Op = protocol.OpTx
	tx := h.Handle(protocol.Request{
		Header: header,
		BatchItems: []protocol.BatchItem{
			{Op: protocol.OpSet, Key: []byte("tx-prefix"), Value: []byte("must-not-commit")},
			{Op: protocol.OpExpire, Key: []byte("absent"), TTLMs: 0},
		},
	})
	if tx.Status != protocol.StatusInvalidArgument || len(tx.BatchResults) != 0 {
		t.Fatalf("TX response = %#v, want INVALID_ARGUMENT without results", tx)
	}
	if _, err := store.Get("tx-prefix"); !errors.Is(err, storage.ErrEntryNotFound) {
		t.Fatalf("invalid TX partially committed prefix: Get error = %v", err)
	}
}

func TestHandlerConcurrentTransactionCalls(t *testing.T) {
	store := storage.NewMemoryStore()
	h, err := handler.New(store)
	if err != nil {
		t.Fatal(err)
	}
	const workers = 16
	const iterations = 50
	start := make(chan struct{})
	var wg sync.WaitGroup
	for worker := 0; worker < workers; worker++ {
		worker := worker
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for i := 0; i < iterations; i++ {
				value := []byte(fmt.Sprintf("%d:%d", worker, i))
				resp := h.Handle(protocol.Request{
					Header: protocol.Header{Op: protocol.OpTx, ClientID: uint64(worker + 1), RequestID: uint64(i + 1), Sequence: uint32(i + 1)},
					BatchItems: []protocol.BatchItem{
						{Op: protocol.OpSet, Key: []byte("handler:shared:a"), Value: value},
						{Op: protocol.OpSet, Key: []byte("handler:shared:b"), Value: value},
					},
				})
				if resp.Status != protocol.StatusOK || len(resp.BatchResults) != 2 {
					t.Errorf("Handle TX response = %#v", resp)
					return
				}
			}
		}()
	}
	close(start)
	wg.Wait()
	left, err := store.Get("handler:shared:a")
	if err != nil {
		t.Fatal(err)
	}
	right, err := store.Get("handler:shared:b")
	if err != nil {
		t.Fatal(err)
	}
	if string(left.Data) != string(right.Data) {
		t.Fatalf("concurrent Handler TX left=%q right=%q", left.Data, right.Data)
	}
}
