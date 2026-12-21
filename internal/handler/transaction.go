package handler

import (
	"errors"
	"math"
	"time"

	"kvdb/internal/protocol"
	"kvdb/internal/storage"
)

// ExecuteTransaction runs a validated transaction queue through the storage executor.
func (h *Handler) ExecuteTransaction(queue []protocol.Packet) protocol.Response {
	ops := make([]storage.TxOperation, len(queue))
	for i, packet := range queue {
		op, err := toTxOperation(packet)
		if err != nil {
			return protocol.Response{Status: protocol.StatusOf(err), Message: err.Error()}
		}
		ops[i] = op
	}

	results, err := h.store.ExecuteTx(ops)
	if err != nil {
		status := statusOfStorageError(err)

		return protocol.Response{Status: status, Message: status.String()}
	}
	if len(results) != len(queue) {
		return protocol.Response{
			Status:  protocol.StatusInternalError,
			Message: "unexpected number of transaction results",
		}
	}

	batchResults := make([]protocol.BatchResult, len(results))
	for i, result := range results {
		batchResults[i] = toTxResult(queue[i].Op, result)
	}

	return protocol.Response{
		Status:       protocol.StatusOK,
		BatchResults: batchResults,
	}
}

//nolint:cyclop
func toTxOperation(packet protocol.Packet) (storage.TxOperation, error) {
	req := packet.Request
	if req == nil || packet.Response != nil {
		return storage.TxOperation{}, protocol.ErrBadRequest
	}
	if req.TTLMs > uint64(math.MaxInt64/int64(time.Millisecond)) {
		return storage.TxOperation{}, protocol.ErrInvalidArgument
	}

	var op storage.TxOp
	switch packet.Op {
	case protocol.OpGet:
		op = storage.TxGet
	case protocol.OpSet:
		op = storage.TxSet
	case protocol.OpSetNX:
		op = storage.TxSetNX
	case protocol.OpDel:
		op = storage.TxDel
	case protocol.OpTTL:
		op = storage.TxTTL
	case protocol.OpExpire:
		op = storage.TxExpire
	default:
		return storage.TxOperation{}, protocol.ErrInvalidArgument
	}

	return storage.TxOperation{
		Op:    op,
		Key:   string(req.Key),
		Value: storage.NewStringValue(req.Value),
		TTL:   time.Duration(req.TTLMs) * time.Millisecond,
	}, nil
}

//nolint:cyclop
func toTxResult(op protocol.OpCode, result storage.TxRes) protocol.BatchResult {
	resp := protocol.BatchResult{Op: op, Status: protocol.StatusOK}
	if result.Err != nil {
		if op == protocol.OpTTL && errors.Is(result.Err, storage.ErrKeyNoTTL) {
			resp.TTLMs = -1

			return resp
		}

		resp.Status = statusOfStorageError(result.Err)
		if resp.Status != protocol.StatusNotFound {
			resp.Message = resp.Status.String()
		}

		return resp
	}

	switch op {
	case protocol.OpGet:
		resp.Value = result.Value.Data
	case protocol.OpSetNX:
		if !result.Created {
			resp.Status = protocol.StatusNotSet
		}
	case protocol.OpDel:
		resp.Deleted = result.Deleted
	case protocol.OpTTL:
		if result.TTL > 0 {
			resp.TTLMs = result.TTL.Milliseconds()
		}
	}

	return resp
}
