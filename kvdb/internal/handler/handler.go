package handler

import (
	"errors"
	"time"

	"kvdb/internal/protocol"
	"kvdb/internal/storage"
)

// Store defines the storage operations required by Handler.
type Store interface {
	Get(key string) (storage.Value, error)
	Set(key string, value storage.Value, ttl time.Duration) error
	SetNX(key string, value storage.Value, ttl time.Duration) (bool, error)
	Del(key string) bool
	TTL(key string) (time.Duration, error)
	Expire(key string, ttl time.Duration) error
	Keys(pattern string) ([]string, error)
	ExecuteTx(ops []storage.TxOperation) ([]storage.TxRes, error)
}

var _ Store = (*storage.MemoryStore)(nil)

// Handler dispatches commands to storage.
type Handler struct {
	store Store
}

func New(store Store) (*Handler, error) {
	if store == nil {
		return nil, errors.New("store must not be nil")
	}

	return &Handler{store: store}, nil
}

// Handle dispatches the request to the appropriate storage operation.
func (h *Handler) Handle(packet protocol.Packet) protocol.Response {
	if packet.Request == nil || packet.Response != nil {
		return protocol.Response{
			Status:  protocol.StatusBadRequest,
			Message: protocol.ErrBadRequest.Error(),
		}
	}

	switch packet.Op {
	case protocol.OpBatch:
		return h.handleBatch(packet.Request)
	case protocol.OpMulti, protocol.OpExec, protocol.OpDiscard:
		return protocol.Response{
			Status:  protocol.StatusInvalidArgument,
			Message: "transaction command is not supported",
		}
	default:
		return h.handleCommand(packet.Op, packet.Request)
	}
}

func (h *Handler) handleBatch(req *protocol.Request) protocol.Response {
	results := make([]protocol.BatchResult, len(req.BatchItems))
	for i, item := range req.BatchItems {
		resp := h.handleCommand(item.Op, &protocol.Request{
			Key:   item.Key,
			Value: item.Value,
			TTLMs: item.TTLMs,
		})
		results[i] = protocol.BatchResult{
			Op:      item.Op,
			Status:  resp.Status,
			Value:   resp.Value,
			TTLMs:   resp.TTLMs,
			Deleted: resp.Deleted,
			Message: resp.Message,
		}
	}

	return protocol.Response{
		Status:       protocol.StatusOK,
		BatchResults: results,
	}
}

// handleCommand runs a single storage command.
//
//nolint:cyclop,funlen
func (h *Handler) handleCommand(op protocol.OpCode, req *protocol.Request) protocol.Response {
	resp := protocol.Response{Status: protocol.StatusOK}

	key := string(req.Key)
	ttl := time.Duration(req.TTLMs) * time.Millisecond

	var err error

	switch op {
	case protocol.OpPing:
		// No storage operation required.

	case protocol.OpGet:
		var value storage.Value
		value, err = h.store.Get(key)
		if err == nil {
			resp.Value = value.Data
		}

	case protocol.OpSet:
		value := storage.NewStringValue(req.Value)
		err = h.store.Set(key, value, ttl)

	case protocol.OpSetNX:
		value := storage.NewStringValue(req.Value)

		var created bool
		created, err = h.store.SetNX(key, value, ttl)
		if err == nil && !created {
			resp.Status = protocol.StatusNotSet
		}

	case protocol.OpDel:
		if h.store.Del(key) {
			resp.Deleted = 1
		}

	case protocol.OpTTL:
		var remaining time.Duration
		remaining, err = h.store.TTL(key)

		switch {
		case errors.Is(err, storage.ErrKeyNoTTL):
			resp.TTLMs = -1
			err = nil

		case err == nil:
			if remaining > 0 {
				resp.TTLMs = int64(remaining / time.Millisecond)
			}
		}

	case protocol.OpExpire:
		err = h.store.Expire(key, ttl)

	case protocol.OpKeys:
		var keys []string
		keys, err = h.store.Keys(req.Pattern)
		if err == nil && len(keys) != 0 {
			resp.Keys = make([][]byte, len(keys))
			for i, key := range keys {
				resp.Keys[i] = []byte(key)
			}
		}

	default:
		resp.Status = protocol.StatusUnknownOpCode
		resp.Message = protocol.ErrUnknownOpcode.Error()

		return resp
	}

	if err != nil {
		resp.Status = statusOfStorageError(err)
		if resp.Status != protocol.StatusNotFound {
			resp.Message = resp.Status.String()
		}
	}

	return resp
}

// statusOfStorageError maps storage errors to protocol statuses.
func statusOfStorageError(err error) protocol.Status {
	switch {
	case errors.Is(err, storage.ErrEntryNotFound):
		return protocol.StatusNotFound

	case errors.Is(err, storage.ErrTTLInvalid),
		errors.Is(err, storage.ErrInvalidPattern),
		errors.Is(err, storage.ErrInvalidOperation):
		return protocol.StatusInvalidArgument

	default:
		return protocol.StatusInternalError
	}
}
