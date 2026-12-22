package main

import (
	"errors"
	"math"
	"testing"

	"kvdb/internal/protocol"
)

func TestParseRequestValidCases(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		args []string
		op   protocol.OpCode
		want protocol.Request
	}{
		{name: "command name is case insensitive", args: []string{"PiNg"}, op: protocol.OpPing, want: protocol.Request{}},
		{name: "SET permits empty value", args: []string{"SET", "key", ""}, op: protocol.OpSet, want: protocol.Request{Key: []byte("key"), Value: []byte{}}},
		{name: "SET without TTL", args: []string{"set", "key", "value"}, op: protocol.OpSet, want: protocol.Request{Key: []byte("key"), Value: []byte("value")}},
		{name: "SET zero TTL", args: []string{"set", "key", "value", "0"}, op: protocol.OpSet, want: protocol.Request{Key: []byte("key"), Value: []byte("value")}},
		{name: "SETNX zero TTL", args: []string{"setnx", "key", "value", "0"}, op: protocol.OpSetNX, want: protocol.Request{Key: []byte("key"), Value: []byte("value")}},
		{name: "SET max TTL", args: []string{"set", "key", "value", "9223372036854"}, op: protocol.OpSet, want: protocol.Request{Key: []byte("key"), Value: []byte("value"), TTLMs: 9223372036854}},
		{name: "EXPIRE one millisecond", args: []string{"expire", "key", "1"}, op: protocol.OpExpire, want: protocol.Request{Key: []byte("key"), TTLMs: 1}},
		{name: "KEYS empty regexp", args: []string{"keys", ""}, op: protocol.OpKeys, want: protocol.Request{Pattern: ""}},
		{name: "GET", args: []string{"get", "key"}, op: protocol.OpGet, want: protocol.Request{Key: []byte("key")}},
		{name: "DEL", args: []string{"del", "key"}, op: protocol.OpDel, want: protocol.Request{Key: []byte("key")}},
		{name: "TTL", args: []string{"ttl", "key"}, op: protocol.OpTTL, want: protocol.Request{Key: []byte("key")}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := parseRequest(tc.args)
			if err != nil {
				t.Fatalf("parseRequest(%q): %v", tc.args, err)
			}
			if got.Op != tc.op || got.Request == nil {
				t.Fatalf("parseRequest(%q) returned packet %#v, want request for %s", tc.args, got, tc.op)
			}
			req := got.Request
			if string(req.Key) != string(tc.want.Key) || string(req.Value) != string(tc.want.Value) ||
				req.TTLMs != tc.want.TTLMs || req.Pattern != tc.want.Pattern {
				t.Fatalf("parseRequest(%q) returned body %#v, want %#v", tc.args, *req, tc.want)
			}
		})
	}
}

func TestParseTTLBoundariesAndInvalidValues(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		input   string
		want    uint64
		wantErr bool
	}{
		{name: "zero", input: "0", want: 0},
		{name: "one", input: "1", want: 1},
		{name: "maximum duration", input: "9223372036854", want: 9223372036854},
		{name: "above maximum duration", input: "9223372036855", want: 9223372036855},
		{name: "uint64 overflow", input: "18446744073709551616", wantErr: true},
		{name: "negative", input: "-1", wantErr: true},
		{name: "fractional", input: "1.5", wantErr: true},
		{name: "empty", input: "", wantErr: true},
		{name: "whitespace", input: " 1", wantErr: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := parseTTL(tc.input)
			if (err != nil) != tc.wantErr {
				t.Fatalf("parseTTL(%q) error = %v, wantErr %v", tc.input, err, tc.wantErr)
			}
			if err == nil && got != tc.want {
				t.Fatalf("parseTTL(%q) = %d, want %d", tc.input, got, tc.want)
			}
		})
	}
}

func TestParseRequestRejectsInvalidCommandsAndArguments(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		args []string
	}{
		{name: "no command"},
		{name: "unknown command", args: []string{"unknown"}},
		{name: "PING extra argument", args: []string{"ping", "x"}},
		{name: "SET missing value", args: []string{"set", "k"}},
		{name: "SET too many arguments", args: []string{"set", "k", "v", "1", "extra"}},
		{name: "KEYS missing pattern", args: []string{"keys"}},
		{name: "DEL extra argument", args: []string{"del", "k", "x"}},
		{name: "SET negative TTL", args: []string{"set", "k", "v", "-1"}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := parseRequest(tc.args); err == nil {
				t.Fatalf("parseRequest(%q) unexpectedly succeeded", tc.args)
			}
		})
	}
}

func TestParseRequestLeavesRepresentableErrorsForServer(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name string
		args []string
		op   protocol.OpCode
		key  string
		ttl  uint64
	}{
		{name: "GET missing key", args: []string{"get"}, op: protocol.OpGet},
		{name: "EXPIRE zero TTL", args: []string{"expire", "k", "0"}, op: protocol.OpExpire, key: "k"},
		{name: "EXPIRE missing TTL", args: []string{"expire", "k"}, op: protocol.OpExpire, key: "k"},
		{
			name: "SET TTL above duration limit",
			args: []string{"set", "k", "v", "9223372036855"},
			op:   protocol.OpSet,
			key:  "k",
			ttl:  9223372036855,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			packet, err := parseRequest(tc.args)
			if err != nil {
				t.Fatalf("parseRequest(%q): %v", tc.args, err)
			}
			if packet.Op != tc.op || packet.Request == nil {
				t.Fatalf("parseRequest(%q) returned packet %#v, want request for %s", tc.args, packet, tc.op)
			}
			req := packet.Request
			if string(req.Key) != tc.key || req.TTLMs != tc.ttl {
				t.Fatalf("request key and TTL = (%q, %d), want (%q, %d)", req.Key, req.TTLMs, tc.key, tc.ttl)
			}
			if err := protocol.ValidateRequest(packet.Op, req.ToPbRequest()); !errors.Is(err, protocol.ErrInvalidArgument) {
				t.Fatalf("ValidateRequest(%q) = %v, want %v", tc.args, err, protocol.ErrInvalidArgument)
			}
		})
	}
}

func TestCheckArgsBounds(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		args []string
		min  int
		max  int
		ok   bool
	}{
		{args: nil, min: 0, max: 0, ok: true},
		{args: []string{"a"}, min: 1, max: 1, ok: true},
		{args: []string{"a", "b"}, min: 1, max: 2, ok: true},
		{args: nil, min: 1, max: 2},
		{args: []string{"a", "b", "c"}, min: 1, max: 2},
		{args: []string{"a"}, min: 2, max: 1},
	} {
		err := checkArgs(tc.args, tc.min, tc.max)
		if (err == nil) != tc.ok {
			t.Fatalf("checkArgs(%q, %d, %d) = %v, want success=%v", tc.args, tc.min, tc.max, err, tc.ok)
		}
	}
}

func TestParseTTLDoesNotOverflowAtUint64Boundary(t *testing.T) {
	t.Parallel()
	if ttl, err := parseTTL("18446744073709551615"); err != nil || ttl != math.MaxUint64 {
		t.Fatalf("parseTTL(MaxUint64) = (%d, %v), want (%d, nil)", ttl, err, uint64(math.MaxUint64))
	}
	if _, err := parseTTL("18446744073709551616"); err == nil {
		t.Fatal("uint64 overflow must be rejected")
	}
}
