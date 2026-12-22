package main

import (
	"slices"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"
	"kvdb/internal/protocol"
)

func FuzzCLIParsing(f *testing.F) {
	for _, line := range []string{"", `SET 'a key' "" 0`, `BATCH SET key value\, , GET key`, `EXPIRE k 18446744073709551616`, `SET a "unterminated`, "GET\tkey", "KEYS [", "GET"} {
		f.Add(line)
	}
	f.Fuzz(func(t *testing.T, line string) {
		if len(line) > 8192 {
			return
		}
		args, err := splitCommandLine(line)
		if err != nil || len(args) == 0 {
			return
		}
		for _, arg := range args {
			if len(arg) > len(line) {
				t.Fatal("lexer enlarged an argument")
			}
		}
		packet, err := parseRequest(args)
		if err != nil {
			return
		}
		if packet.Request == nil || packet.Response != nil || packet.Op.Validate() != nil {
			t.Fatal("parser returned an invalid envelope")
		}
		packet.RequestID = 1
		wire, err := packet.ToPbPacket()
		if err != nil {
			t.Fatal(err)
		}
		data, err := protocol.Encode(wire)
		// Invalid UTF-8 flowing into the string field KEYS is rejected by Protobuf.
		if err != nil {
			return
		}
		decoded, err := protocol.Decode(data)
		if err != nil || !proto.Equal(wire, decoded) {
			t.Fatalf("parsed request changed on the wire: %v", err)
		}
	})
}

func FuzzCLIQuotedArg(f *testing.F) {
	for _, s := range []string{"", "two words", "\t,\\", "a\x00b", "'quoted'"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, value string) {
		if len(value) > 8192 || strings.Contains(value, `"`) {
			return
		}
		got, err := splitCommandLine(`SET key "` + value + `"`)
		if err != nil || !slices.Equal(got, []string{"SET", "key", value}) {
			t.Fatalf("quoted value %q: args %q, error %v", value, got, err)
		}
	})
}
