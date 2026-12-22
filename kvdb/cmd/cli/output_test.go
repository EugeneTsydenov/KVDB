package main

import (
	"os"
	"reflect"
	"strings"
	"testing"

	"kvdb/internal/protocol"
)

func TestSplitCommandLineQuotes(t *testing.T) {
	for _, tc := range []struct {
		name, line string
		want       []string
		wantErr    bool
	}{
		{"whitespace", "  GET\tkey\r", []string{"GET", "key"}, false},
		{"quoted space", `SET "a key" 'a "value"'`, []string{"SET", "a key", `a "value"`}, false},
		{"empty quoted value", `SET key ""`, []string{"SET", "key", ""}, false},
		{"concatenated segments and UTF-8", `SET key pre' мир'post`, []string{"SET", "key", "pre мирpost"}, false},
		{"unterminated double quote", `GET "key`, nil, true},
		{"unterminated single quote", `GET 'key`, nil, true},
		{"empty input", "\t ", nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := splitCommandLine(tc.line)
			if (err != nil) != tc.wantErr || !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("got %q, %v, want %q (error=%t)", got, err, tc.want, tc.wantErr)
			}
		})
	}
}

func TestParseBatchSyntax(t *testing.T) {
	line := `BATCH SET "a key" tail\, , GET "a key", DEL "a key"`
	args, err := splitCommandLine(line)
	if err != nil {
		t.Fatal(err)
	}
	packet, err := parseRequest(args)
	if err != nil {
		t.Fatal(err)
	}
	want := []protocol.BatchItem{
		{Op: protocol.OpSet, Key: []byte("a key"), Value: []byte("tail,")},
		{Op: protocol.OpGet, Key: []byte("a key")}, {Op: protocol.OpDel, Key: []byte("a key")},
	}
	if packet.Op != protocol.OpBatch || packet.Request == nil || !reflect.DeepEqual(packet.Request.BatchItems, want) {
		t.Fatalf("unexpected BATCH: %+v", packet.Request)
	}
	for _, tc := range []struct {
		name      string
		args      []string
		errorPart string
	}{
		{"trailing separator", []string{"BATCH", "GET", "k,"}, "batch item 2"},
		{"empty first command", []string{"BATCH", ",", "GET", "k"}, "batch item 1"},
		{"unsupported command", []string{"BATCH", "GET", "k,", "MULTI"}, "batch item 2"},
		{"nested BATCH", []string{"BATCH", "BATCH", "GET", "k"}, "batch item 1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := parseRequest(tc.args); err == nil || !strings.Contains(err.Error(), tc.errorPart) {
				t.Fatalf("parse error = %v, want %q", err, tc.errorPart)
			}
		})
	}
}

func TestPrintResponseFormatsOutput(t *testing.T) {
	for _, tc := range []struct {
		name string
		op   protocol.OpCode
		resp protocol.Response
		want string
	}{
		{"binary GET", protocol.OpGet, protocol.Response{Status: protocol.StatusOK, Value: []byte{0, 255}}, "\"\\x00\\xff\"\n"},
		{"empty GET", protocol.OpGet, protocol.Response{Status: protocol.StatusOK}, "\n"},
		{"queued", protocol.OpGet, protocol.Response{Status: protocol.StatusQueued}, "QUEUED\n"},
		{"KEYS", protocol.OpKeys, protocol.Response{Status: protocol.StatusOK, Keys: [][]byte{[]byte("a b"), []byte("c")}}, "1) \"a b\"\n2) \"c\"\n"},
		{"BATCH with operation names", protocol.OpBatch, protocol.Response{Status: protocol.StatusOK, BatchResults: []protocol.BatchResult{{Op: protocol.OpDel, Status: protocol.StatusOK, Deleted: 1}, {Op: protocol.OpTTL, Status: protocol.StatusOK, TTLMs: -1}}}, "1) DEL (integer) 1\n2) TTL (integer) -1\n"},
		{"EXEC without operation names", protocol.OpExec, protocol.Response{Status: protocol.StatusOK, BatchResults: []protocol.BatchResult{{Op: protocol.OpGet, Status: protocol.StatusNotFound}, {Op: protocol.OpSet, Status: protocol.StatusInvalidArgument, Message: "bad argument"}, {Op: protocol.OpSetNX, Status: protocol.StatusNotSet}}}, "1) NOT_FOUND\n2) INVALID_ARGUMENT: bad argument\n3) NOT_SET\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := captureResponseOutput(t, func() {
				if err := printResponse(tc.op, tc.resp); err != nil {
					t.Fatal(err)
				}
			})
			if got != tc.want {
				t.Fatalf("output = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestPrintResponseReportsExecAbort(t *testing.T) {
	err := printResponse(protocol.OpExec, protocol.Response{Status: protocol.StatusExecAbort})
	if err == nil || err.Error() != "EXECABORT: "+protocol.ErrExecAbort.Error() {
		t.Fatalf("EXEC error = %v", err)
	}
}

// Keep these tests serial because the CLI formatter writes to os.Stdout directly.
func captureResponseOutput(t *testing.T, run func()) string {
	t.Helper()
	file, err := os.CreateTemp(t.TempDir(), "stdout")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	previous := os.Stdout
	os.Stdout = file
	defer func() { os.Stdout = previous }()
	run()
	output, err := os.ReadFile(file.Name())
	if err != nil {
		t.Fatal(err)
	}
	return string(output)
}
