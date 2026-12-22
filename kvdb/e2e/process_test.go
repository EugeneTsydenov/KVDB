//go:build linux && e2e

package e2e

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"syscall"
	"testing"
	"time"

	"kvdb/internal/client"
	"kvdb/internal/protocol"
)

const profileAddr = "127.0.0.1:6060"

func TestProcessRejectsInvalidFlagsAndOccupiedPort(t *testing.T) {
	for _, tc := range []struct {
		arg, want string
		code      int
	}{
		{"-max-connections=0", "max-connections must be greater than zero", 1},
		{"-max-connections=-1", "max-connections must be greater than zero", 1},
		{"-max-connections=invalid", "invalid value", 2},
		{"-idle-timeout=0s", "idle-timeout must be greater than zero", 1},
		{"-idle-timeout=-1s", "idle-timeout must be greater than zero", 1},
		{"-idle-timeout=invalid", "invalid value", 2},
	} {
		t.Run(tc.arg, func(t *testing.T) { wantStartupError(t, tc.arg, tc.code, tc.want) })
	}
	t.Run("occupied port", func(t *testing.T) {
		startServer(t)
		wantStartupError(t, "", 1, "address already in use")
		wantCLI(t, serverAddr, "PONG\n", "ping")
	})
}

func wantStartupError(t *testing.T, arg string, code int, want string) {
	t.Helper()
	var args []string
	if arg != "" {
		args = append(args, arg)
	}
	ctx, cancel := context.WithTimeout(context.Background(), commandTimeout)
	defer cancel()
	r := invoke(ctx, serverBin, "", args...)
	if r.code != code || r.stdout != "" || !strings.Contains(r.stderr, want) {
		t.Fatalf("startup %q: %+v; want exit %d and %q", arg, r, code, want)
	}
}

func TestProcessConnectionFlags(t *testing.T) {
	t.Run("max connections", func(t *testing.T) {
		startServer(t, "-max-connections=1")
		var c *client.Client
		ctx, cancel := context.WithTimeout(context.Background(), commandTimeout)
		defer cancel()
		if !poll(ctx, func() bool {
			candidate, err := client.New(serverAddr, time.Second)
			if err != nil {
				return false
			}
			r, err := candidate.Do(protocol.Packet{Op: protocol.OpPing, Request: &protocol.Request{}})
			if err != nil || r.Status != protocol.StatusOK {
				_ = candidate.Close()
				return false
			}
			c = candidate
			return true
		}) {
			t.Fatal("could not admit the first connection after readiness")
		}
		t.Cleanup(func() { _ = c.Close() })
		r := runCLI(serverAddr, "", "ping")
		if r.code != 1 || r.stdout != "" || !strings.Contains(r.stderr, "frame") {
			t.Fatalf("excess connection: %+v", r)
		}
		wireRequest(t, c, protocol.OpPing, protocol.Request{})
		if err := c.Close(); err != nil {
			t.Fatal(err)
		}
		waitReady(t, serverAddr, nil)
	})
	t.Run("idle timeout", func(t *testing.T) {
		startServer(t, "-idle-timeout=300ms")
		c := connectTCP(t, serverAddr)
		if err := c.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
			t.Fatal(err)
		}
		wantEOF(t, c)
		wantCLI(t, serverAddr, "PONG\n", "ping")
	})
}

func dialProcessClient(t *testing.T) *client.Client {
	t.Helper()
	c, err := client.New(serverAddr, commandTimeout)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func wireRequest(t *testing.T, c *client.Client, op protocol.OpCode, req protocol.Request) protocol.Response {
	t.Helper()
	r, err := c.Do(protocol.Packet{Op: op, Request: &req})
	if err != nil || r.Status != protocol.StatusOK {
		t.Fatalf("%s: %+v, %v", op, r, err)
	}
	return r
}

func TestProcessPprofFlag(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		t.Run(fmt.Sprintf("enabled=%t", enabled), func(t *testing.T) {
			var p *serverProcess
			if enabled {
				p = startServer(t, "-pprof")
			} else {
				p = startServer(t)
				checkPortFree(t, profileAddr)
			}
			hc := &http.Client{Timeout: commandTimeout, Transport: &http.Transport{}}
			t.Cleanup(hc.CloseIdleConnections)
			body, err := readProfile(hc, "")
			if enabled {
				if err != nil || !strings.Contains(body, "goroutine") {
					t.Fatalf("pprof index: %q, %v", body, err)
				}
				assertProfileBoundOnlyToLoopback(t, p.cmd.Process.Pid)
			} else if err == nil {
				t.Fatal("pprof responds with default flags")
			}
			p.signal(t, syscall.SIGTERM)
			p.wait(t)
			checkPortFree(t, profileAddr)
		})
	}
}

func readProfile(hc *http.Client, suffix string) (string, error) {
	r, err := hc.Get("http://" + profileAddr + "/debug/pprof/" + suffix)
	if err != nil {
		return "", err
	}
	defer r.Body.Close()
	if r.StatusCode != http.StatusOK {
		return "", fmt.Errorf("pprof: %s", r.Status)
	}
	b, err := io.ReadAll(io.LimitReader(r.Body, 2<<20))
	return string(b), err
}

// Check the process-owned listener addresses in procfs, including dual-stack wildcard sockets.
func assertProfileBoundOnlyToLoopback(t *testing.T, pid int) {
	t.Helper()
	base := fmt.Sprintf("/proc/%d", pid)
	entries, err := os.ReadDir(base + "/fd")
	if err != nil {
		t.Fatal(err)
	}
	sockets := map[string]bool{}
	for _, entry := range entries {
		target, err := os.Readlink(base + "/fd/" + entry.Name())
		if err == nil && strings.HasPrefix(target, "socket:[") {
			sockets[strings.TrimSuffix(strings.TrimPrefix(target, "socket:["), "]")] = true
		}
	}
	found := false
	for _, table := range []string{"tcp", "tcp6"} {
		data, err := os.ReadFile(base + "/net/" + table)
		if err != nil {
			t.Fatal(err)
		}
		for _, line := range strings.Split(string(data), "\n") {
			fields := strings.Fields(line)
			if len(fields) < 10 || fields[3] != "0A" || !sockets[fields[9]] || !strings.HasSuffix(fields[1], ":17AC") {
				continue
			}
			found = true
			if table != "tcp" || fields[1] != "0100007F:17AC" {
				t.Errorf("pprof listens on %s %s, want IPv4 loopback only", table, fields[1])
			}
		}
	}
	if !found {
		t.Fatal("could not find process-owned pprof listener")
	}
}

func TestProcessShutdownSignals(t *testing.T) {
	for _, sig := range []syscall.Signal{syscall.SIGINT, syscall.SIGTERM} {
		t.Run(sig.String(), func(t *testing.T) {
			p := startServer(t)
			idle := connectTCP(t, serverAddr)
			// Observe QUEUED before delivering the signal so this is a real open session.
			for i, op := range []protocol.OpCode{protocol.OpMulti, protocol.OpSet} {
				req := protocol.Request{}
				if i == 1 {
					req.Key = []byte("uncommitted")
					req.Value = []byte("value")
				}
				want := protocol.StatusOK
				if i == 1 {
					want = protocol.StatusQueued
				}
				sendPacket(t, idle, protocol.Packet{RequestID: uint64(i + 1), Op: op, Request: &req})
				if r := readPacket(t, idle); r.Response == nil || r.Response.Status != want {
					t.Fatalf("%s: %+v", op, r)
				}
			}
			p.signal(t, sig)
			wantEOF(t, idle)
			assertNoListener(t)
			p.wait(t)
			checkPortFree(t, ":9000")
		})
	}
}

func assertNoListener(t *testing.T) {
	t.Helper()
	c, err := net.DialTimeout("tcp", serverAddr, time.Second)
	if err == nil {
		_ = c.Close()
		t.Fatal("the server accepted a new connection during shutdown")
	}
	if !errors.Is(err, syscall.ECONNREFUSED) {
		t.Fatalf("dial during shutdown: %v", err)
	}
}

func sendPacket(t *testing.T, w io.Writer, p protocol.Packet) {
	t.Helper()
	packet, err := p.ToPbPacket()
	if err != nil {
		t.Fatal(err)
	}
	data, err := protocol.Encode(packet)
	if err != nil {
		t.Fatal(err)
	}
	if err := protocol.WriteFrame(w, data); err != nil {
		t.Fatal(err)
	}
}

func readPacket(t *testing.T, r io.Reader) protocol.Packet {
	t.Helper()
	data, err := protocol.ReadFrame(r)
	if err != nil {
		t.Fatal(err)
	}
	pb, err := protocol.Decode(data)
	if err != nil {
		t.Fatal(err)
	}
	p, err := protocol.PacketFromPb(pb)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func TestProcessShutdownDrainsInFlightResponse(t *testing.T) {
	p := startServer(t, "-pprof")
	setup := dialProcessClient(t)
	const keyCount = 15000
	for first := 0; first < keyCount; first += 500 {
		var items []protocol.BatchItem
		for i := first; i < first+500; i++ {
			key := fmt.Sprintf("drain:%06d%s", i, strings.Repeat("x", 244))
			items = append(items, protocol.BatchItem{Op: protocol.OpSet, Key: []byte(key)})
		}
		r := wireRequest(t, setup, protocol.OpBatch, protocol.Request{BatchItems: items})
		if len(r.BatchResults) != len(items) {
			t.Fatalf("fixture SET result count = %d", len(r.BatchResults))
		}
		for _, result := range r.BatchResults {
			if result.Status != protocol.StatusOK {
				t.Fatalf("fixture SET: %+v", result)
			}
		}
	}
	// Admit the request before shutdown and stop reading until pprof sees the
	// server blocked on the TCP write. A completed request cannot satisfy this condition.
	c := connectTCP(t, serverAddr)
	idle := connectTCP(t, serverAddr)
	sendPacket(t, idle, protocol.Packet{RequestID: 1, Op: protocol.OpPing, Request: &protocol.Request{}})
	if pong := readPacket(t, idle); pong.Response == nil || pong.Response.Status != protocol.StatusOK {
		t.Fatalf("idle client handshake: %+v", pong)
	}
	if err := c.SetReadBuffer(32 << 10); err != nil {
		t.Fatal(err)
	}
	sendPacket(t, c, protocol.Packet{RequestID: 44, Op: protocol.OpKeys, Request: &protocol.Request{Pattern: "^drain:"}})
	hc := &http.Client{Timeout: time.Second, Transport: &http.Transport{}}
	defer hc.CloseIdleConnections()
	ctx, cancel := context.WithTimeout(context.Background(), commandTimeout)
	defer cancel()
	var profileErr error
	if !poll(ctx, func() bool {
		var goroutines string
		goroutines, profileErr = readProfile(hc, "goroutine?debug=2")
		for _, stack := range strings.Split(goroutines, "\n\n") {
			if strings.Contains(stack, "[IO wait]") && strings.Contains(stack, "protocol.WriteFrameBuffers") {
				return true
			}
		}
		return false
	}) {
		t.Fatalf("could not observe blocked TCP reply in pprof: %v", profileErr)
	}
	p.signal(t, syscall.SIGTERM)
	wantEOF(t, idle)
	assertNoListener(t)
	if err := c.SetReadBuffer(1 << 20); err != nil {
		t.Fatal(err)
	}
	packet := readPacket(t, c)
	if packet.RequestID != 44 || packet.Op != protocol.OpKeys || packet.Response == nil || packet.Response.Status != protocol.StatusOK || len(packet.Response.Keys) != keyCount {
		t.Fatalf("in-flight KEYS did not produce the complete reply (ID=%d op=%v)", packet.RequestID, packet.Op)
	}
	wantEOF(t, c)
	p.wait(t)
	checkPortFree(t, ":9000")
}
