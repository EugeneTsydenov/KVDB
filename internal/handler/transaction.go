package handler

import (
	"errors"
	"time"

	"kvdb/internal/protocol"
	"kvdb/internal/storage"
)

func (h *Handler) handleTx(req protocol.Request) protocol.Response {
	ops := make([]storage.TxOperation, len(req.BatchItems))
	for i, item := range req.BatchItems {
		op, ok := txOp(item.Op)
		if !ok || item.TTLMs > protocol.MaxTTLMs {
			return txFailure(req.Header, protocol.StatusInvalidArgument)
		}
		ops[i] = storage.TxOperation{
			Op:    op,
			Key:   string(item.Key),
			Value: storage.NewStringValue(item.Value),
			TTL:   time.Duration(item.TTLMs) * time.Millisecond,
		}
	}

	results, err := h.store.ExecuteTransaction(ops)
	if err != nil {
		return txFailure(req.Header, txErrorStatus(err))
	}
	if len(results) != len(ops) {
		return txFailure(req.Header, protocol.StatusInternalError)
	}

	batchResults := make([]protocol.BatchResult, len(results))
	for i, result := range results {
		converted, ok := txBatchResult(req.BatchItems[i].Op, result)
		if !ok {
			return txFailure(req.Header, protocol.StatusInternalError)
		}
		batchResults[i] = converted
	}

	return protocol.Response{Header: req.Header, Status: protocol.StatusOK, BatchResults: batchResults}
}

func txFailure(header protocol.Header, status protocol.Status) protocol.Response {
	return protocol.Response{Header: header, Status: status, Message: status.String()}
}

func txErrorStatus(err error) protocol.Status {
	switch {
	case errors.Is(err, storage.ErrEmptyTransaction),
		errors.Is(err, storage.ErrInvalidTxArguments),
		errors.Is(err, storage.ErrUnsupportedTxOperation),
		errors.Is(err, storage.ErrTTLInvalid):
		return protocol.StatusInvalidArgument
	default:
		return protocol.StatusInternalError
	}
}

func txOp(op protocol.OpCode) (storage.TxOp, bool) {
	switch op {
	case protocol.OpGet:
		return storage.TxGet, true
	case protocol.OpSet:
		return storage.TxSet, true
	case protocol.OpSetNX:
		return storage.TxSetNX, true
	case protocol.OpDel:
		return storage.TxDel, true
	case protocol.OpTTL:
		return storage.TxTTL, true
	case protocol.OpExpire:
		return storage.TxExpire, true
	default:
		return 0, false
	}
}

func txBatchResult(op protocol.OpCode, result storage.TxResult) (protocol.BatchResult, bool) {
	resp := protocol.BatchResult{Op: op, Status: protocol.StatusOK}
	switch {
	case errors.Is(result.Err, storage.ErrEntryNotFound):
		resp.Status = protocol.StatusNotFound

		return resp, op == protocol.OpGet || op == protocol.OpTTL || op == protocol.OpExpire
	case op == protocol.OpTTL && errors.Is(result.Err, storage.ErrKeyNoTTL):
		resp.TTLMs = -1

		return resp, true
	case result.Err != nil:
		return protocol.BatchResult{}, false
	}

	if op == protocol.OpSetNX && !result.Created {
		resp.Status = protocol.StatusNotSet
	} else {
		resp.Value = result.Value.Data
		resp.Deleted = result.Deleted
		resp.TTLMs = result.TTL.Milliseconds()
	}

	return resp, true
}
