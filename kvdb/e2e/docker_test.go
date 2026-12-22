//go:build linux && docker_e2e

package e2e

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

// Use an explicit local socket so a developer's deployment context is never selected.
func localDocker(t *testing.T) string {
	t.Helper()
	bin, err := exec.LookPath("docker")
	if err != nil {
		t.Skipf("Docker CLI unavailable: %v", err)
	}
	host := "unix:///var/run/docker.sock"
	if socket := os.Getenv("DOCKER_HOST"); strings.HasPrefix(socket, "unix:///") {
		host = socket
	}
	if r := dockerCall(bin, host, commandTimeout, "info", "--format", "{{.ServerVersion}}"); r.err != nil {
		t.Skipf("local Docker daemon unavailable at %s: %v, %s", host, r.err, strings.TrimSpace(r.stderr))
	}
	return host
}

func dockerCall(bin, host string, timeout time.Duration, args ...string) commandResult {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return invoke(ctx, bin, "", append([]string{"--host", host}, args...)...)
}

func TestDockerKVDBLifecycle(t *testing.T) {
	host := localDocker(t)
	bin := "docker"
	mustDocker := func(timeout time.Duration, args ...string) string {
		t.Helper()
		r := dockerCall(bin, host, timeout, args...)
		if r.err != nil {
			t.Fatalf("docker %q: exit=%d, error=%v\nstdout:\n%s\nstderr:\n%s", args, r.code, r.err, r.stdout, r.stderr)
		}
		return strings.TrimSpace(r.stdout)
	}
	var suffix [8]byte
	if _, err := rand.Read(suffix[:]); err != nil {
		t.Fatal(err)
	}
	name := "kvdb-e2e-" + hex.EncodeToString(suffix[:])
	image := name + ":test"
	remove := func(args ...string) {
		t.Helper()
		r := dockerCall(bin, host, 20*time.Second, args...)
		if r.err != nil && !strings.Contains(r.stderr, "No such container") && !strings.Contains(r.stderr, "No such image") {
			t.Errorf("docker cleanup %q: %v, %s", args, r.err, r.stderr)
		}
	}
	t.Cleanup(func() { remove("image", "rm", image) })
	root, err := filepath.Abs("..")
	if err != nil {
		t.Fatal(err)
	}
	mustDocker(4*time.Minute, "build", "--tag", image, root)
	var exposed map[string]json.RawMessage
	ports := mustDocker(commandTimeout, "image", "inspect", "--format", "{{json .Config.ExposedPorts}}", image)
	if err := json.Unmarshal([]byte(ports), &exposed); err != nil {
		t.Fatal(err)
	}
	if _, ok := exposed["9000/tcp"]; !ok {
		// Report the image metadata defect without skipping the runtime checks.
		t.Errorf("image EXPOSE metadata = %s; expected the server's 9000/tcp port", ports)
	}
	t.Cleanup(func() {
		if t.Failed() {
			r := dockerCall(bin, host, commandTimeout, "logs", name)
			t.Logf("container %s logs:\n%s%s", name, r.stdout, r.stderr)
		}
		remove("container", "rm", "-f", name)
	})
	id := mustDocker(commandTimeout, "create", "--name", name, "-p", "127.0.0.1::9000", image)
	mustDocker(20*time.Second, "start", id)
	mappedAddr := func() string {
		t.Helper()
		addr := mustDocker(commandTimeout, "port", id, "9000/tcp")
		ip, port, err := net.SplitHostPort(addr)
		if err != nil || ip != "127.0.0.1" || port == "0" || port == "" {
			t.Fatalf("unexpected 9000/tcp mapping %q: %v", addr, err)
		}
		return addr
	}
	addr := mappedAddr()
	waitReady(t, addr, nil)
	logs := dockerCall(bin, host, commandTimeout, "logs", id)
	if logs.err != nil || !strings.Contains(logs.stdout+logs.stderr, "KVDB TCP server listening on :9000") {
		t.Fatalf("container startup log: %+v", logs)
	}
	wantCLI(t, addr, "PONG\n", "ping")
	wantCLI(t, addr, "OK\n", "set", "remove", "hello")
	wantCLI(t, addr, "hello\n", "get", "remove")
	wantCLI(t, addr, "(integer) 1\n", "del", "remove")
	wantCLI(t, addr, "NOT_FOUND\n", "get", "remove")
	wantCLI(t, addr, "OK\n", "set", "volatile", "memory only")

	since := time.Now().Add(-time.Second)
	mustDocker(25*time.Second, "stop", "--time", "20", id)
	state := mustDocker(commandTimeout, "container", "inspect", "--format", "{{.State.Running}} {{.State.ExitCode}}", id)
	if state != "false 0" {
		t.Errorf("state after docker stop = %q, want stopped with exit code 0", state)
	}
	events := mustDocker(commandTimeout, "events", "--since", since.Format(time.RFC3339Nano), "--until", time.Now().Format(time.RFC3339Nano),
		"--filter", "container="+id, "--filter", "event=kill", "--format", "{{index .Actor.Attributes \"signal\"}}")
	if events != strconv.Itoa(15) {
		t.Errorf("docker stop kill events = %q; want only SIGTERM (15)", events)
	}

	mustDocker(20*time.Second, "start", id)
	addr = mappedAddr()
	waitReady(t, addr, nil)
	wantCLI(t, addr, "NOT_FOUND\n", "get", "volatile")
	wantCLI(t, addr, "OK\n", "set", "fresh", "after restart")
	wantCLI(t, addr, "after restart\n", "get", "fresh")
	mustDocker(25*time.Second, "stop", "--time", "20", id)
}
