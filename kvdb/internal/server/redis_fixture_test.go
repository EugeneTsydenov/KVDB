//go:build redis_diff && unix

package server

import (
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"kvdb/internal/client"
	"kvdb/internal/expiration"
	"kvdb/internal/handler"
	"kvdb/internal/storage"
)

const redisVersion = "7.4.2"
const diffTimeout = 3 * time.Second

type diffFixture struct{ redisSocket, kvAddr string }

func startDifferential(t *testing.T) diffFixture {
	t.Helper()
	bin := os.Getenv("KVDB_REDIS_SERVER")
	if bin == "" {
		bin = "redis-server"
	}
	path, err := exec.LookPath(bin)
	if err != nil {
		t.Fatalf("Redis %s required: set KVDB_REDIS_SERVER to a local redis-server binary: %v", redisVersion, err)
	}
	versionCtx, stopVersion := context.WithTimeout(context.Background(), diffTimeout)
	versionOut, err := exec.CommandContext(versionCtx, path, "--version").CombinedOutput()
	stopVersion()
	if err != nil || !strings.Contains(" "+string(versionOut)+" ", " v="+redisVersion+" ") {
		t.Fatalf("Redis version must be %s, got %q (%v)", redisVersion, versionOut, err)
	}
	t.Logf("reference: %s", strings.TrimSpace(string(versionOut)))

	// A private, short Unix socket path avoids both port races and external Redis instances.
	dir, err := os.MkdirTemp("", "kvdb-redis-diff-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := os.RemoveAll(dir); err != nil {
			t.Error(err)
		}
	})
	socket := filepath.Join(dir, "redis.sock")
	logPath := filepath.Join(dir, "redis.log")
	log, err := os.Create(logPath)
	if err != nil {
		t.Fatal(err)
	}
	// Do not load a system Redis config. Disable both TCP and persistence.
	procCtx, killRedis := context.WithTimeout(context.Background(), 45*time.Second)
	redis := exec.CommandContext(procCtx, path, "--port", "0", "--unixsocket", socket, "--unixsocketperm", "700", "--save", "", "--appendonly", "no", "--dir", dir, "--daemonize", "no", "--loglevel", "notice")
	redis.Stdout, redis.Stderr = log, log
	err = redis.Start()
	_ = log.Close()
	if err != nil {
		killRedis()
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- redis.Wait(); close(done) }()
	t.Cleanup(func() {
		defer killRedis()
		_ = redis.Process.Signal(syscall.SIGTERM)
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("Redis exit: %v", err)
			}
		case <-time.After(diffTimeout):
			killRedis()
			select {
			case <-done:
			case <-time.After(diffTimeout):
				t.Error("could not reap Redis")
			}
			t.Error("Redis did not shut down on SIGTERM")
		}
		if t.Failed() {
			data, _ := os.ReadFile(logPath)
			t.Logf("Redis pid %d output:\n%s", redis.Process.Pid, data)
		}
	})
	deadline := time.Now().Add(diffTimeout)
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for {
		c, e := net.DialTimeout("unix", socket, 100*time.Millisecond)
		if e == nil {
			_ = c.Close()
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("Redis unix socket not ready: %v", e)
		}
		select {
		case err := <-done:
			t.Fatalf("Redis exited before ready: %v", err)
		case <-tick.C:
		}
	}
	store := storage.NewMemoryStore(64)
	h, err := handler.New(store)
	if err != nil {
		t.Fatal(err)
	}
	s, err := New("127.0.0.1:0", h)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	served := make(chan error, 1)
	go func() { served <- s.Serve(ctx) }()
	var workers sync.WaitGroup
	workers.Add(1)
	go expiration.NewWorker(store, 256, 100*time.Millisecond).Start(ctx, &workers)
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-served:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(shutdownTimeout + diffTimeout):
			t.Error("KVDB did not stop")
		}
		workers.Wait()
	})
	return diffFixture{socket, s.listener.Addr().String()}
}

func (f diffFixture) redis(t *testing.T) *redisAdapter {
	t.Helper()
	c, err := net.DialTimeout("unix", f.redisSocket, diffTimeout)
	if err != nil {
		t.Fatal(err)
	}
	a := newRedisAdapter(c)
	t.Cleanup(func() { _ = a.conn.Close() })
	return a
}

func (f diffFixture) kvdb(t *testing.T) *kvAdapter {
	t.Helper()
	c, err := client.New(f.kvAddr, diffTimeout)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return &kvAdapter{conn: c}
}

type comparison struct {
	t           *testing.T
	redis, kvdb diffAdapter
	history     []string
}

func (f diffFixture) compare(t *testing.T) *comparison {
	return &comparison{t: t, redis: f.redis(t), kvdb: f.kvdb(t)}
}

func (c *comparison) both(cmd diffCommand) (observed, observed) {
	c.t.Helper()
	r, rerr := c.redis.do(cmd)
	k, kerr := c.kvdb.do(cmd)
	line := fmt.Sprintf("%s\n Redis: %s → %s (%v)\n KVDB:  %s → %s (%v)", cmd, r.raw, r.result, rerr, k.raw, k.result, kerr)
	if len(c.history) == 12 {
		c.history = c.history[1:]
	}
	c.history = append(c.history, line)
	if rerr != nil || kerr != nil {
		c.fail("adapter or transport error")
	}
	return r, k
}

func (c *comparison) equal(cmd diffCommand, want diffResult) {
	c.t.Helper()
	r, k := c.both(cmd)
	if !sameResult(r.result, want) || !sameResult(k.result, want) {
		c.fail("expected %s on both servers", want)
	}
}

func (c *comparison) fail(format string, args ...any) {
	c.t.Helper()
	c.t.Fatalf("Redis %s: %s\nRecent logical commands and replies:\n%s", redisVersion, fmt.Sprintf(format, args...), strings.Join(c.history, "\n"))
}
