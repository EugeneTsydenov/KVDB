package main

import (
	"testing"

	"kvdb/internal/protocol"
)

func TestParseRequestValidCases(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		args []string
		want protocol.Request
	}{
		{name: "command name is case insensitive", args: []string{"PiNg"}, want: protocol.Request{Header: protocol.Header{Op: protocol.OpPing}}},
		{name: "SET permits empty value", args: []string{"SET", "key", ""}, want: protocol.Request{Header: protocol.Header{Op: protocol.OpSet}, Key: []byte("key"), Value: []byte{}}},
		{name: "SET without TTL", args: []string{"set", "key", "value"}, want: protocol.Request{Header: protocol.Header{Op: protocol.OpSet}, Key: []byte("key"), Value: []byte("value")}},
		{name: "SET zero TTL", args: []string{"set", "key", "value", "0"}, want: protocol.Request{Header: protocol.Header{Op: protocol.OpSet}, Key: []byte("key"), Value: []byte("value")}},
		{name: "SETNX zero TTL", args: []string{"setnx", "key", "value", "0"}, want: protocol.Request{Header: protocol.Header{Op: protocol.OpSetNX}, Key: []byte("key"), Value: []byte("value")}},
		{name: "SET max TTL", args: []string{"set", "key", "value", "9223372036854"}, want: protocol.Request{Header: protocol.Header{Op: protocol.OpSet}, Key: []byte("key"), Value: []byte("value"), TTLMs: protocol.MaxTTLMs}},
		{name: "EXPIRE one millisecond", args: []string{"expire", "key", "1"}, want: protocol.Request{Header: protocol.Header{Op: protocol.OpExpire}, Key: []byte("key"), TTLMs: 1}},
		{name: "KEYS empty regexp", args: []string{"keys", ""}, want: protocol.Request{Header: protocol.Header{Op: protocol.OpKeys}, Pattern: ""}},
		{name: "GET", args: []string{"get", "key"}, want: protocol.Request{Header: protocol.Header{Op: protocol.OpGet}, Key: []byte("key")}},
		{name: "DEL", args: []string{"del", "key"}, want: protocol.Request{Header: protocol.Header{Op: protocol.OpDel}, Key: []byte("key")}},
		{name: "TTL", args: []string{"ttl", "key"}, want: protocol.Request{Header: protocol.Header{Op: protocol.OpTTL}, Key: []byte("key")}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := parseRequest(tc.args)
			if err != nil {
				t.Fatalf("parseRequest(%q): %v", tc.args, err)
			}
			if got.Header != tc.want.Header || string(got.Key) != string(tc.want.Key) ||
				string(got.Value) != string(tc.want.Value) || got.TTLMs != tc.want.TTLMs || got.Pattern != tc.want.Pattern {
				t.Fatalf("parseRequest(%q) = %#v, want %#v", tc.args, got, tc.want)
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
		{name: "maximum", input: "9223372036854", want: protocol.MaxTTLMs},
		{name: "maximum plus one", input: "9223372036855", wantErr: true},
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
		{name: "GET missing argument", args: []string{"get"}},
		{name: "SET missing value", args: []string{"set", "k"}},
		{name: "SET too many arguments", args: []string{"set", "k", "v", "1", "extra"}},
		{name: "EXPIRE zero TTL", args: []string{"expire", "k", "0"}},
		{name: "EXPIRE missing TTL", args: []string{"expire", "k"}},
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
	if _, err := parseTTL("18446744073709551615"); err == nil {
		t.Fatal("ParseUint max value must be rejected because it exceeds MaxTTLMs")
	}
	if _, err := parseTTL("18446744073709551616"); err == nil {
		t.Fatal("uint64 overflow must be rejected")
	}
}
