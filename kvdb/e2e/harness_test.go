//go:build linux && (e2e || docker_e2e)

// Process E2E: go -C kvdb test -tags=e2e -count=1 ./e2e
// Docker E2E:  go -C kvdb test -tags=docker_e2e -count=1 ./e2e
package e2e

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

const serverAddr = "127.0.0.1:9000"
const commandTimeout = 5 * time.Second
const shutdownWait = 15 * time.Second

var serverBin, cliBin string

func TestMain(m *testing.M) { os.Exit(runSuite(m)) }

func runSuite(m *testing.M) int {
	dir, err := os.MkdirTemp("", "kvdb-e2e-bin-*")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	defer os.RemoveAll(dir)
	serverBin, cliBin = filepath.Join(dir, "kvdb-server"), filepath.Join(dir, "kvdb-cli")
	for _, build := range []struct{ path, pkg string }{{serverBin, "./cmd/server"}, {cliBin, "./cmd/cli"}} {
		ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
		cmd := exec.CommandContext(ctx, "go", "build", "-o", build.path, build.pkg)
		cmd.Dir = ".."
		out, err := cmd.CombinedOutput()
		cancel()
		if err != nil {
			fmt.Fprintf(os.Stderr, "build %s: %v\n%s", build.pkg, err, out)
			return 1
		}
	}
	return m.Run()
}

type commandResult struct {
	stdout, stderr string
	code           int
	err            error
}

func invoke(ctx context.Context, bin, input string, args ...string) commandResult {
	cmd := exec.CommandContext(ctx, bin, args...)
	cmd.Stdin = strings.NewReader(input)
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	err := cmd.Run()
	code := 0
	if err != nil {
		var exit *exec.ExitError
		code = -1
		if errors.As(err, &exit) {
			code = exit.ExitCode()
		}
	}
	return commandResult{stdout.String(), stderr.String(), code, err}
}

func runCLI(addr, input string, args ...string) commandResult {
	ctx, cancel := context.WithTimeout(context.Background(), commandTimeout)
	defer cancel()
	return invoke(ctx, cliBin, input, append([]string{"-addr", addr, "-timeout", "2s"}, args...)...)
}

func wantCLI(t *testing.T, addr, want string, args ...string) {
	t.Helper()
	r := runCLI(addr, "", args...)
	if r.err != nil || r.stderr != "" || r.stdout != want {
		t.Fatalf("CLI %q: exit=%d, error=%v, stdout=%q, stderr=%q; want stdout=%q", args, r.code, r.err, r.stdout, r.stderr, want)
	}
}

func wantCLIError(t *testing.T, addr, want string, args ...string) {
	t.Helper()
	r := runCLI(addr, "", args...)
	if r.code != 1 || r.stdout != "" || !strings.Contains(r.stderr, want) {
		t.Fatalf("CLI %q: exit=%d stdout=%q stderr=%q; want exit 1 and %q", args, r.code, r.stdout, r.stderr, want)
	}
}

func poll(ctx context.Context, attempt func() bool) bool {
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for {
		if attempt() {
			return true
		}
		select {
		case <-ctx.Done():
			return false
		case <-ticker.C:
		}
	}
}

func waitReady(t *testing.T, addr string, process *serverProcess) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var r commandResult
	ok := poll(ctx, func() bool {
		if process != nil {
			select {
			case <-process.done:
				t.Fatalf("server exited before readiness: %v", process.err)
			default:
			}
			log, err := os.ReadFile(process.logPath)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Contains(log, []byte("KVDB TCP server listening on :9000")) {
				return false
			}
		}
		r = invoke(ctx, cliBin, "", "-addr", addr, "-timeout", "150ms", "ping")
		return r.err == nil && r.stdout == "PONG\n" && r.stderr == ""
	})
	if !ok {
		t.Fatalf("no PONG at %s: exit=%d stdout=%q stderr=%q, error=%v", addr, r.code, r.stdout, r.stderr, r.err)
	}
}

// The production binary binds a fixed port. Serialize cooperating test processes too.
func lockProcessPorts(t *testing.T) {
	t.Helper()
	path := filepath.Join(os.TempDir(), fmt.Sprintf("kvdb-e2e-process-%d.lock", os.Getuid()))
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = f.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	if !poll(ctx, func() bool {
		err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
		if err == nil {
			return true
		}
		if !errors.Is(err, syscall.EWOULDBLOCK) {
			t.Fatal(err)
		}
		return false
	}) {
		t.Fatal("timed out waiting for the fixed-port E2E lock")
	}
}

func checkPortFree(t *testing.T, addr string) {
	t.Helper()
	l, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatalf("port %s is unavailable: %v", addr, err)
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
}

type serverProcess struct {
	cmd     *exec.Cmd
	logPath string
	done    chan struct{}
	err     error // Written before closing done.
}

func startServer(t *testing.T, args ...string) *serverProcess {
	t.Helper()
	lockProcessPorts(t)
	checkPortFree(t, ":9000")
	if len(args) > 0 && args[0] == "-pprof" {
		checkPortFree(t, "127.0.0.1:6060")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	logPath := filepath.Join(t.TempDir(), "server.log")
	log, err := os.Create(logPath)
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	p := &serverProcess{cmd: exec.CommandContext(ctx, serverBin, args...), logPath: logPath, done: make(chan struct{})}
	p.cmd.Stdout, p.cmd.Stderr = log, log
	err = p.cmd.Start()
	_ = log.Close()
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	go func() { p.err = p.cmd.Wait(); close(p.done) }()
	t.Cleanup(func() {
		defer cancel()
		_ = p.cmd.Process.Signal(syscall.SIGTERM)
		select {
		case <-p.done:
		case <-time.After(shutdownWait):
			_ = p.cmd.Process.Kill()
			<-p.done
			t.Error("test server required SIGKILL")
		}
		if t.Failed() {
			data, _ := os.ReadFile(logPath)
			t.Logf("server PID %d output:\n%s", p.cmd.Process.Pid, data)
		}
	})
	waitReady(t, serverAddr, p)
	return p
}

func (p *serverProcess) signal(t *testing.T, sig syscall.Signal) {
	t.Helper()
	if err := p.cmd.Process.Signal(sig); err != nil {
		t.Fatalf("signal %v: %v", sig, err)
	}
}

func (p *serverProcess) wait(t *testing.T) {
	t.Helper()
	select {
	case <-p.done:
		if p.err != nil {
			t.Fatalf("server exit: %v", p.err)
		}
	case <-time.After(shutdownWait):
		t.Fatal("server did not stop after signal")
	}
}

func connectTCP(t *testing.T, addr string) *net.TCPConn {
	t.Helper()
	c, err := net.DialTimeout("tcp", addr, commandTimeout)
	if err != nil {
		t.Fatal(err)
	}
	tcp := c.(*net.TCPConn)
	t.Cleanup(func() { _ = tcp.Close() })
	if err := tcp.SetDeadline(time.Now().Add(shutdownWait)); err != nil {
		t.Fatal(err)
	}
	return tcp
}

func wantEOF(t *testing.T, r io.Reader) {
	t.Helper()
	var b [1]byte
	n, err := r.Read(b[:])
	if n != 0 || !errors.Is(err, io.EOF) {
		t.Fatalf("read got %d bytes, %v; want EOF", n, err)
	}
}
