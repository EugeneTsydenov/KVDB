//go:build nonfunctional && linux

package server

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"kvdb/internal/handler"
	p "kvdb/internal/protocol"
	"kvdb/internal/protocol/pb"
	"kvdb/internal/storage"
)

const shutdownChildFlag = "KVDB_QA_SHUTDOWN_CHILD"

type shutdownFixtureHandler struct {
	Handler
	release             <-chan struct{}
	execDone, shortDone chan struct{}
}

func (h *shutdownFixtureHandler) ExecuteTransaction(q []p.Packet) p.Response {
	fmt.Println("QA EXEC admitted")
	<-h.release
	defer close(h.execDone)
	return h.Handler.ExecuteTransaction(q)
}

func (h *shutdownFixtureHandler) Handle(req p.Packet) p.Response {
	if req.Op == p.OpGet && string(req.Request.Key) == "short" {
		fmt.Println("QA short admitted")
		<-h.release
		defer close(h.shortDone)
	}
	return h.Handler.Handle(req)
}

// The parent runs this helper in a dedicated process, so SIGTERM never reaches
// the Go test runner. The gates are test-only; the actual TCP server drains them.
func TestNonfunctionalSignalChild(t *testing.T) {
	mode := os.Getenv(shutdownChildFlag)
	if mode == "" {
		return
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM)
	defer stop()
	store := storage.NewMemoryStore(64)
	if err := store.Set("short", storage.NewStringValue([]byte("already confirmed")), 0); err != nil {
		t.Fatal(err)
	}
	h, err := handler.New(store)
	if err != nil {
		t.Fatal(err)
	}
	release := make(chan struct{})
	go func() { _, _ = bufio.NewReader(os.Stdin).ReadString('\n'); close(release) }()
	gated := &shutdownFixtureHandler{Handler: h, release: release, execDone: make(chan struct{}), shortDone: make(chan struct{})}
	s, err := NewWithConfig("127.0.0.1:0", gated, Config{MaxConnections: 40, IdleTimeout: 30 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	fmt.Println("QA addr", s.listener.Addr().String())
	err = s.Serve(ctx)
	if mode == "forced" {
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("forced shutdown = %v", err)
		}
	} else if err != nil {
		t.Fatal(err)
	}
	fmt.Println("QA Serve returned", mode)
	waitSignal(t, gated.execDone, "held EXEC did not finish after release")
	if mode == "graceful" {
		waitSignal(t, gated.shortDone, "held short command did not finish")
	}
	waitConnections(t, s, 0)
	if _, err := store.Get("uncommitted"); !errors.Is(err, storage.ErrEntryNotFound) {
		t.Fatalf("abandoned MULTI mutated storage: %v", err)
	}
	if got, err := store.Get("commit"); err != nil || string(got.Data) != "done" {
		t.Fatalf("admitted EXEC result %q/%v", got.Data, err)
	}
	if got, err := store.Get("short"); err != nil || string(got.Data) != "already confirmed" {
		t.Fatalf("confirmed value changed: %q/%v", got.Data, err)
	}
	fmt.Println("QA storage and slots verified")
}

type signalChild struct {
	cmd   *exec.Cmd
	input io.WriteCloser
	lines chan string
	done  chan error
}

func startSignalChild(t *testing.T, mode string) *signalChild {
	t.Helper()
	bin, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	cmd := exec.CommandContext(ctx, bin, "-test.run=^TestNonfunctionalSignalChild$", "-test.v")
	cmd.SysProcAttr = &syscall.SysProcAttr{Pdeathsig: syscall.SIGKILL}
	cmd.Env = append(os.Environ(), shutdownChildFlag+"="+mode)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "child.stderr")
	stderr, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stderr = stderr
	err = cmd.Start()
	_ = stderr.Close()
	if err != nil {
		t.Fatal(err)
	}
	child := &signalChild{cmd: cmd, input: stdin, lines: make(chan string, 32), done: make(chan error, 1)}
	go func() {
		sc := bufio.NewScanner(stdout)
		for sc.Scan() {
			select {
			case child.lines <- sc.Text():
			case <-ctx.Done():
			}
		}
		err := sc.Err()
		close(child.lines)
		child.done <- errors.Join(err, cmd.Wait())
		close(child.done)
	}()
	t.Cleanup(func() {
		_ = stdin.Close()
		cancel()
		select {
		case <-child.done:
		case <-time.After(networkWait):
			t.Error("could not reap shutdown subprocess")
		}
		if t.Failed() {
			data, _ := os.ReadFile(path)
			t.Logf("shutdown child stderr: %s", data)
		}
	})
	return child
}

func (c *signalChild) event(t *testing.T, prefix string) string {
	t.Helper()
	timer := time.NewTimer(shutdownTimeout + networkWait)
	defer timer.Stop()
	for {
		select {
		case line, ok := <-c.lines:
			if !ok {
				t.Fatalf("shutdown child exited before %q", prefix)
			}
			t.Log(line)
			if strings.HasPrefix(line, prefix) {
				return strings.TrimPrefix(line, prefix)
			}
		case <-timer.C:
			t.Fatalf("shutdown child did not report %q", prefix)
		}
	}
}

func TestNonfunctionalShutdownUnderLoad(t *testing.T) {
	for _, mode := range []string{"graceful", "forced"} {
		t.Run(mode, func(t *testing.T) {
			child := startSignalChild(t, mode)
			addr := child.event(t, "QA addr ")
			execConn, abandoned := dialWire(t, addr), dialWire(t, addr)
			multi, set, execute := p.OpMulti.ToPbOperation(), p.OpSet.ToPbOperation(), p.OpExec.ToPbOperation()
			for _, tx := range []struct {
				conn       *net.TCPConn
				key, value string
			}{{execConn, "commit", "done"}, {abandoned, "uncommitted", "never"}} {
				sendRequest(t, tx.conn, 1, multi, &pb.Request{})
				expectWire(t, tx.conn, 1, multi, p.StatusOK)
				sendRequest(t, tx.conn, 2, set, &pb.Request{Key: []byte(tx.key), Value: []byte(tx.value)})
				expectWire(t, tx.conn, 2, set, p.StatusQueued)
			}
			sendRequest(t, execConn, 3, execute, &pb.Request{})
			child.event(t, "QA EXEC admitted")
			var short *net.TCPConn
			if mode == "graceful" {
				short = dialWire(t, addr)
				sendRequest(t, short, 1, p.OpGet.ToPbOperation(), &pb.Request{Key: []byte("short")})
				child.event(t, "QA short admitted")
			}
			peers := []*net.TCPConn{abandoned}
			var start sync.WaitGroup
			// All these connections remain open across SIGTERM. Half contain an incomplete frame.
			for i := range 24 {
				conn := dialWire(t, addr)
				peers = append(peers, conn)
				sendRequest(t, conn, 1, p.OpPing.ToPbOperation(), &pb.Request{})
				expectWire(t, conn, 1, p.OpPing.ToPbOperation(), p.StatusOK)
				if i%2 == 0 {
					start.Go(func() { _, _ = conn.Write([]byte{0, 0, 0, 8, 1}) })
				}
			}
			start.Wait()
			for _, conn := range append(append([]*net.TCPConn{}, peers...), execConn) {
				if err := conn.SetReadDeadline(time.Now().Add(shutdownTimeout + networkWait)); err != nil {
					t.Fatal(err)
				}
			}
			started := time.Now()
			if err := child.cmd.Process.Signal(syscall.SIGTERM); err != nil {
				t.Fatal(err)
			}
			for _, conn := range peers {
				expectTCPClosed(t, conn)
			}
			if conn, err := net.DialTimeout("tcp", addr, workloadTimeout); err == nil {
				_ = conn.Close()
				t.Fatal("server accepted connection after shutdown")
			}
			if mode == "forced" {
				expectTCPClosed(t, execConn)
				if time.Since(started) < shutdownTimeout {
					t.Fatal("busy connection was closed before shutdown timeout")
				}
				child.event(t, "QA Serve returned forced")
				t.Log("forced EXEC lost its reply; its outcome was unknown to the TCP client")
			}
			if _, err := io.WriteString(child.input, "release\n"); err != nil {
				t.Fatal(err)
			}
			if mode == "graceful" {
				reply := expectWire(t, execConn, 3, execute, p.StatusOK)
				if len(reply.GetBatchResults()) != 1 || reply.GetBatchResults()[0].GetStatus() != p.StatusOK.ToPbStatus() {
					t.Fatalf("incomplete EXEC reply: %v", reply)
				}
				reply = expectWire(t, short, 1, p.OpGet.ToPbOperation(), p.StatusOK)
				if string(reply.GetValue()) != "already confirmed" {
					t.Fatalf("short reply changed: %v", reply)
				}
				expectTCPClosed(t, execConn)
				expectTCPClosed(t, short)
			}
			child.event(t, "QA storage and slots verified")
			select {
			case err := <-child.done:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(networkWait):
				t.Fatal("signal child did not exit")
			}
			listener, err := net.Listen("tcp", addr)
			if err != nil {
				t.Fatalf("TCP port was not released: %v", err)
			}
			_ = listener.Close()
			t.Logf("clients=%d mode=%s elapsed=%s", 25, mode, time.Since(started))
		})
	}
}
