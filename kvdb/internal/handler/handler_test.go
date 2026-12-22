package handler_test

import (
	"bytes"
	"errors"
	"reflect"
	"slices"
	"testing"
	"time"

	"kvdb/internal/handler"
	"kvdb/internal/protocol"
	"kvdb/internal/storage"
)

type storeCall struct {
	name    string
	key     string
	value   []byte
	ttl     time.Duration
	pattern string
}

type fakeStore struct {
	calls []storeCall

	getValue  storage.Value
	getErr    error
	setErr    error
	setNX     bool
	setNXErr  error
	del       bool
	ttl       time.Duration
	ttlErr    error
	expireErr error
	keys      []string
	keysErr   error
}

func (s *fakeStore) Get(key string) (storage.Value, error) {
	s.calls = append(s.calls, storeCall{name: "Get", key: key})
	return s.getValue.Clone(), s.getErr
}

func (s *fakeStore) Set(key string, value storage.Value, ttl time.Duration) error {
	s.calls = append(s.calls, storeCall{name: "Set", key: key, value: bytes.Clone(value.Data), ttl: ttl})
	return s.setErr
}

func (s *fakeStore) SetNX(key string, value storage.Value, ttl time.Duration) (bool, error) {
	s.calls = append(s.calls, storeCall{name: "SetNX", key: key, value: bytes.Clone(value.Data), ttl: ttl})
	return s.setNX, s.setNXErr
}

func (s *fakeStore) Del(key string) bool {
	s.calls = append(s.calls, storeCall{name: "Del", key: key})
	return s.del
}

func (s *fakeStore) TTL(key string) (time.Duration, error) {
	s.calls = append(s.calls, storeCall{name: "TTL", key: key})
	return s.ttl, s.ttlErr
}

func (s *fakeStore) Expire(key string, ttl time.Duration) error {
	s.calls = append(s.calls, storeCall{name: "Expire", key: key, ttl: ttl})
	return s.expireErr
}

func (s *fakeStore) Keys(pattern string) ([]string, error) {
	s.calls = append(s.calls, storeCall{name: "Keys", pattern: pattern})
	return append([]string(nil), s.keys...), s.keysErr
}

func (s *fakeStore) ExecuteTx(_ []storage.TxOperation) ([]storage.TxRes, error) {
	s.calls = append(s.calls, storeCall{name: "ExecuteTx"})
	return nil, errors.New("unexpected ExecuteTx call")
}

func requestPacket(op protocol.OpCode, req protocol.Request) protocol.Packet {
	return protocol.Packet{Op: op, RequestID: 42, Request: &req}
}

func TestNewRejectsNilStore(t *testing.T) {
	t.Parallel()
	if h, err := handler.New(nil); err == nil || h != nil {
		t.Fatalf("New(nil) = (%v, %v), want (nil, error)", h, err)
	}
}

func TestHandleCommandsAndExactStoreCalls(t *testing.T) {
	t.Parallel()

	binaryValue := []byte{0x00, 0xff, 0x10, 0x00}
	notFound := errors.Join(errors.New("wrapped storage failure"), storage.ErrEntryNotFound)

	tests := []struct {
		name       string
		packet     protocol.Packet
		configure  func(*fakeStore)
		wantStatus protocol.Status
		wantValue  []byte
		wantTTL    int64
		wantDel    uint64
		wantKeys   [][]byte
		wantMsg    string
		wantCalls  []storeCall
	}{
		{
			name:       "PING never touches Store",
			packet:     requestPacket(protocol.OpPing, protocol.Request{}),
			wantStatus: protocol.StatusOK,
		},
		{
			name:       "unknown operation maps to UNKNOWN_OPCODE without Store access",
			packet:     requestPacket(protocol.OpCode(99), protocol.Request{}),
			wantStatus: protocol.StatusUnknownOpCode,
			wantMsg:    protocol.ErrUnknownOpcode.Error(),
		},
		{
			name:       "GET preserves binary response value",
			packet:     requestPacket(protocol.OpGet, protocol.Request{Key: []byte("binary:key")}),
			configure:  func(s *fakeStore) { s.getValue = storage.NewStringValue(binaryValue) },
			wantStatus: protocol.StatusOK,
			wantValue:  binaryValue,
			wantCalls:  []storeCall{{name: "Get", key: "binary:key"}},
		},
		{
			name: "SET passes the original binary value and converts TTL milliseconds",
			packet: requestPacket(protocol.OpSet, protocol.Request{
				Key:   []byte("k"),
				Value: binaryValue,
				TTLMs: 37,
			}),
			wantStatus: protocol.StatusOK,
			wantCalls:  []storeCall{{name: "Set", key: "k", value: binaryValue, ttl: 37 * time.Millisecond}},
		},
		{
			name:       "SETNX false maps to NOT_SET",
			packet:     requestPacket(protocol.OpSetNX, protocol.Request{Key: []byte("k"), Value: binaryValue}),
			configure:  func(s *fakeStore) { s.setNX = false },
			wantStatus: protocol.StatusNotSet,
			wantCalls:  []storeCall{{name: "SetNX", key: "k", value: binaryValue}},
		},
		{
			name: "SETNX true maps to OK",
			packet: requestPacket(protocol.OpSetNX, protocol.Request{
				Key:   []byte("k"),
				Value: binaryValue,
				TTLMs: 2,
			}),
			configure:  func(s *fakeStore) { s.setNX = true },
			wantStatus: protocol.StatusOK,
			wantCalls:  []storeCall{{name: "SetNX", key: "k", value: binaryValue, ttl: 2 * time.Millisecond}},
		},
		{
			name:       "DEL deleted",
			packet:     requestPacket(protocol.OpDel, protocol.Request{Key: []byte("k")}),
			configure:  func(s *fakeStore) { s.del = true },
			wantStatus: protocol.StatusOK,
			wantDel:    1,
			wantCalls:  []storeCall{{name: "Del", key: "k"}},
		},
		{
			name:       "DEL missing",
			packet:     requestPacket(protocol.OpDel, protocol.Request{Key: []byte("k")}),
			wantStatus: protocol.StatusOK,
			wantDel:    0,
			wantCalls:  []storeCall{{name: "Del", key: "k"}},
		},
		{
			name:       "TTL without expiration is minus one",
			packet:     requestPacket(protocol.OpTTL, protocol.Request{Key: []byte("k")}),
			configure:  func(s *fakeStore) { s.ttlErr = storage.ErrKeyNoTTL },
			wantStatus: protocol.StatusOK,
			wantTTL:    -1,
			wantCalls:  []storeCall{{name: "TTL", key: "k"}},
		},
		{
			name:       "TTL positive remainder below one millisecond rounds to zero",
			packet:     requestPacket(protocol.OpTTL, protocol.Request{Key: []byte("k")}),
			configure:  func(s *fakeStore) { s.ttl = 999 * time.Microsecond },
			wantStatus: protocol.StatusOK,
			wantTTL:    0,
			wantCalls:  []storeCall{{name: "TTL", key: "k"}},
		},
		{
			name:       "TTL rounds positive remainder down",
			packet:     requestPacket(protocol.OpTTL, protocol.Request{Key: []byte("k")}),
			configure:  func(s *fakeStore) { s.ttl = 2*time.Millisecond + 999*time.Microsecond },
			wantStatus: protocol.StatusOK,
			wantTTL:    2,
			wantCalls:  []storeCall{{name: "TTL", key: "k"}},
		},
		{
			name:       "KEYS forwards pattern and returns keys",
			packet:     requestPacket(protocol.OpKeys, protocol.Request{Pattern: `^user:`}),
			configure:  func(s *fakeStore) { s.keys = []string{"user:2", "user:1"} },
			wantStatus: protocol.StatusOK,
			wantKeys:   [][]byte{[]byte("user:2"), []byte("user:1")},
			wantCalls:  []storeCall{{name: "Keys", pattern: `^user:`}},
		},
		{
			name:       "EXPIRE converts TTL milliseconds",
			packet:     requestPacket(protocol.OpExpire, protocol.Request{Key: []byte("k"), TTLMs: 12}),
			wantStatus: protocol.StatusOK,
			wantCalls:  []storeCall{{name: "Expire", key: "k", ttl: 12 * time.Millisecond}},
		},
		{
			name:       "GET wrapped not found has empty Message",
			packet:     requestPacket(protocol.OpGet, protocol.Request{Key: []byte("missing")}),
			configure:  func(s *fakeStore) { s.getErr = notFound },
			wantStatus: protocol.StatusNotFound,
			wantMsg:    "",
			wantCalls:  []storeCall{{name: "Get", key: "missing"}},
		},
		{
			name:       "TTL wrapped not found has empty Message",
			packet:     requestPacket(protocol.OpTTL, protocol.Request{Key: []byte("missing")}),
			configure:  func(s *fakeStore) { s.ttlErr = notFound },
			wantStatus: protocol.StatusNotFound,
			wantMsg:    "",
			wantCalls:  []storeCall{{name: "TTL", key: "missing"}},
		},
		{
			name:       "EXPIRE wrapped not found has empty Message",
			packet:     requestPacket(protocol.OpExpire, protocol.Request{Key: []byte("missing"), TTLMs: 1}),
			configure:  func(s *fakeStore) { s.expireErr = notFound },
			wantStatus: protocol.StatusNotFound,
			wantMsg:    "",
			wantCalls:  []storeCall{{name: "Expire", key: "missing", ttl: time.Millisecond}},
		},
		{
			name:       "invalid pattern maps to INVALID_ARGUMENT",
			packet:     requestPacket(protocol.OpKeys, protocol.Request{Pattern: "["}),
			configure:  func(s *fakeStore) { s.keysErr = storage.ErrInvalidPattern },
			wantStatus: protocol.StatusInvalidArgument,
			wantMsg:    protocol.StatusInvalidArgument.String(),
			wantCalls:  []storeCall{{name: "Keys", pattern: "["}},
		},
		{
			name:       "invalid TTL maps to INVALID_ARGUMENT",
			packet:     requestPacket(protocol.OpSet, protocol.Request{Key: []byte("k"), Value: []byte("v")}),
			configure:  func(s *fakeStore) { s.setErr = storage.ErrTTLInvalid },
			wantStatus: protocol.StatusInvalidArgument,
			wantMsg:    protocol.StatusInvalidArgument.String(),
			wantCalls:  []storeCall{{name: "Set", key: "k", value: []byte("v")}},
		},
		{
			name:       "unexpected storage error maps to INTERNAL_ERROR",
			packet:     requestPacket(protocol.OpGet, protocol.Request{Key: []byte("k")}),
			configure:  func(s *fakeStore) { s.getErr = errors.New("disk exploded") },
			wantStatus: protocol.StatusInternalError,
			wantMsg:    protocol.StatusInternalError.String(),
			wantCalls:  []storeCall{{name: "Get", key: "k"}},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			store := &fakeStore{}
			if tc.configure != nil {
				tc.configure(store)
			}
			h, err := handler.New(store)
			if err != nil {
				t.Fatal(err)
			}
			resp := h.Handle(tc.packet)
			if resp.Status != tc.wantStatus {
				t.Errorf("Status = %s, want %s", resp.Status, tc.wantStatus)
			}
			if !bytes.Equal(resp.Value, tc.wantValue) {
				t.Errorf("Value = %v, want %v", resp.Value, tc.wantValue)
			}
			if resp.TTLMs != tc.wantTTL {
				t.Errorf("TTLMs = %d, want %d", resp.TTLMs, tc.wantTTL)
			}
			if resp.Deleted != tc.wantDel {
				t.Errorf("Deleted = %d, want %d", resp.Deleted, tc.wantDel)
			}
			if !slices.EqualFunc(resp.Keys, tc.wantKeys, bytes.Equal) {
				t.Errorf("Keys = %#v, want %#v", resp.Keys, tc.wantKeys)
			}
			if resp.Message != tc.wantMsg {
				t.Errorf("Message = %q, want %q", resp.Message, tc.wantMsg)
			}
			if !reflect.DeepEqual(store.calls, tc.wantCalls) {
				t.Errorf("Store calls = %#v, want %#v", store.calls, tc.wantCalls)
			}
		})
	}
}

func TestHandleUnknownOperationDoesNotTouchStore(t *testing.T) {
	t.Parallel()
	store := &fakeStore{}
	h, err := handler.New(store)
	if err != nil {
		t.Fatal(err)
	}
	resp := h.Handle(requestPacket(protocol.OpCode(99), protocol.Request{}))
	if resp.Status != protocol.StatusUnknownOpCode || resp.Message == "" {
		t.Fatalf("unknown op response = %#v, want UNKNOWN_OPCODE with Message", resp)
	}
	if len(store.calls) != 0 {
		t.Fatalf("unknown operation called Store: %#v", store.calls)
	}
}
