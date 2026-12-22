//go:build linux && e2e

package e2e

import (
	"bufio"
	"context"
	"io"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestProcessCLICommands(t *testing.T) {
	startServer(t)
	for _, tc := range []struct {
		args []string
		out  string
	}{
		{[]string{"ping"}, "PONG\n"},
		{[]string{"get", "missing"}, "NOT_FOUND\n"},
		{[]string{"set", "app:key", "first"}, "OK\n"},
		{[]string{"get", "app:key"}, "first\n"},
		{[]string{"set", "app:key", "second value"}, "OK\n"},
		{[]string{"setnx", "app:key", "ignored"}, "NOT_SET\n"},
		{[]string{"get", "app:key"}, "second value\n"},
		{[]string{"setnx", "app:empty", ""}, "OK\n"},
		{[]string{"get", "app:empty"}, "\n"},
		{[]string{"keys", "^app:(empty|key)$"}, "1) \"app:empty\"\n2) \"app:key\"\n"},
		{[]string{"ttl", "app:key"}, "(integer) -1\n"},
		{[]string{"expire", "app:key", "15000"}, "OK\n"},
	} {
		wantCLI(t, serverAddr, tc.out, tc.args...)
	}
	// Linux argv can carry arbitrary non-NUL bytes. An embedded NUL has no argv representation.
	binary := string([]byte{1, 0xff, '\n'})
	wantCLI(t, serverAddr, "OK\n", "set", "binary", binary)
	wantCLI(t, serverAddr, strconv.Quote(binary)+"\n", "get", "binary")
	r := runCLI(serverAddr, "", "ttl", "app:key")
	ttl, err := strconv.Atoi(strings.TrimSpace(strings.TrimPrefix(r.stdout, "(integer) ")))
	if r.err != nil || r.stderr != "" || err != nil || ttl <= 0 || ttl > 15000 {
		t.Fatalf("TTL after EXPIRE: %+v", r)
	}
	wantCLI(t, serverAddr, "OK\n", "expire", "app:key", "30")
	ctx, cancel := context.WithTimeout(context.Background(), commandTimeout)
	defer cancel()
	if !poll(ctx, func() bool {
		r := invoke(ctx, cliBin, "", "get", "app:key")
		if r.err != nil || r.stderr != "" {
			t.Fatalf("GET during expiration: %+v", r)
		}
		return r.stdout == "NOT_FOUND\n"
	}) {
		t.Fatal("key did not expire")
	}
	wantCLI(t, serverAddr, "(integer) 1\n", "del", "app:empty")
	wantCLI(t, serverAddr, "(integer) 0\n", "del", "app:empty")
	wantCLI(t, serverAddr, "NOT_FOUND\n", "get", "app:empty")
	// Parsing fails before dialing, so an invalid address still produces the local error.
	wantCLIError(t, "invalid-address", "unknown command", "nonesuch")
	wantCLIError(t, "invalid-address", "invalid TTL", "expire", "key", "not-a-number")
	// These requests reach the server and return status-based errors.
	wantCLIError(t, serverAddr, "INVALID_ARGUMENT", "get")
	wantCLIError(t, serverAddr, "INVALID_ARGUMENT", "keys", "[")
	wantCLI(t, serverAddr, "PONG\n", "ping")
}

func TestProcessCLIBatch(t *testing.T) {
	startServer(t)
	wantCLI(t, serverAddr, "1) SET OK\n2) GET first\n3) GET NOT_FOUND\n4) SET OK\n5) GET second\n",
		"batch", "set", "key", "first,", "get", "key,", "get", "missing,", "set", "key", "second,", "get", "key")
	wantCLI(t, serverAddr, "second\n", "get", "key")
	wantCLIError(t, serverAddr, "INVALID_ARGUMENT", "batch", "set", "must-not-exist", "value,", "get")
	wantCLI(t, serverAddr, "NOT_FOUND\n", "get", "must-not-exist")
	wantCLIError(t, serverAddr, "batch item 2", "batch", "get", "key,", "ping")
	wantCLI(t, serverAddr, "PONG\n", "ping")
}

func TestProcessCLIInteractiveTransactions(t *testing.T) {
	startServer(t)
	for _, tc := range []struct {
		name, input, stdout string
		errors              []string
		absent              string
	}{
		{"commit", "PING\nMULTI\nSET key 'two words'\nGET key\nEXEC\nGET key\n", "PONG\nOK\nQUEUED\nQUEUED\n1) OK\n2) two words\ntwo words\n", nil, ""},
		{"discard", "MULTI\nSET discarded data\nDISCARD\nGET discarded\n", "OK\nQUEUED\nOK\nNOT_FOUND\n", nil, "discarded"},
		{"abort", "MULTI\nSET aborted data\nGET\nEXEC\nGET aborted\n", "OK\nQUEUED\nNOT_FOUND\n", []string{"INVALID_ARGUMENT", "EXECABORT"}, "aborted"},
		{"empty", "MULTI\nEXEC\nPING\n", "OK\nPONG\n", nil, ""},
		{"exec without multi", "EXEC\nPING\n", "PONG\n", []string{"INVALID_ARGUMENT"}, ""},
		{"repeat multi", "MULTI\nSET repeated data\nMULTI\nEXEC\nGET repeated\n", "OK\nQUEUED\nNOT_FOUND\n", []string{"INVALID_ARGUMENT", "EXECABORT"}, "repeated"},
		{"abandon", "MULTI\nSET abandoned data\n", "OK\nQUEUED\n", nil, "abandoned"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := runCLI(serverAddr, tc.input, "-i")
			if r.err != nil || r.stdout != tc.stdout {
				t.Fatalf("interactive result %+v; want stdout=%q", r, tc.stdout)
			}
			lines := strings.Split(strings.TrimSuffix(r.stderr, "\n"), "\n")
			if r.stderr == "" {
				lines = nil
			}
			if len(lines) != len(tc.errors) {
				t.Fatalf("stderr=%q, want %d errors", r.stderr, len(tc.errors))
			}
			for i, want := range tc.errors {
				if !strings.HasPrefix(lines[i], "error: "+want) {
					t.Fatalf("error %d = %q, want %s", i, lines[i], want)
				}
			}
			if tc.absent != "" {
				wantCLI(t, serverAddr, "NOT_FOUND\n", "get", tc.absent)
			}
		})
	}
	wantCLI(t, serverAddr, "two words\n", "get", "key")
}

func TestProcessIndependentInteractiveSessions(t *testing.T) {
	startServer(t)
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, cliBin, "-i")
	input, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	output, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	stderr, err := os.CreateTemp(t.TempDir(), "stderr")
	if err != nil {
		t.Fatal(err)
	}
	defer stderr.Close()
	cmd.Stderr = stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = input.Close()
		cancel()
		if cmd.ProcessState == nil {
			_ = cmd.Wait()
		}
		if t.Failed() {
			data, _ := os.ReadFile(stderr.Name())
			t.Logf("interactive stderr: %s", data)
		}
	}()
	send := func(lines string) {
		t.Helper()
		if _, err := io.WriteString(input, lines); err != nil {
			t.Fatal(err)
		}
	}
	scan := bufio.NewScanner(output)
	expect := func(want string) {
		t.Helper()
		if !scan.Scan() || scan.Text() != want {
			t.Fatalf("interactive line %q, error %v; want %q", scan.Text(), scan.Err(), want)
		}
	}
	send("MULTI\nSET isolated first\n")
	expect("OK")
	expect("QUEUED")
	r := runCLI(serverAddr, "MULTI\nGET isolated\nEXEC\n", "-i")
	if r.err != nil || r.stderr != "" || r.stdout != "OK\nQUEUED\n1) NOT_FOUND\n" {
		t.Fatalf("second interactive session: %+v", r)
	}
	send("EXEC\nGET isolated\n")
	if err := input.Close(); err != nil {
		t.Fatal(err)
	}
	expect("1) OK")
	expect("first")
	if scan.Scan() || scan.Err() != nil {
		t.Fatalf("unexpected final output %q, %v", scan.Text(), scan.Err())
	}
	if err := cmd.Wait(); err != nil {
		t.Fatal(err)
	}
	if data, err := os.ReadFile(stderr.Name()); err != nil || len(data) != 0 {
		t.Fatalf("interactive stderr = %q, read error = %v", data, err)
	}
}
