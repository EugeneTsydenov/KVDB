package server

import (
	"context"
	"errors"
	"net"
	"testing"
	"testing/synctest"
	"time"
)

type closeRecordingListener struct {
	net.Listener
	calls int
}

func (l *closeRecordingListener) Close() error { l.calls++; return nil }

type closeRecordingConn struct {
	net.Conn
	calls int
}

func (c *closeRecordingConn) Close() error { c.calls++; return nil }

func TestNewWithConfigRejectsInvalidOptions(t *testing.T) {
	for _, tc := range []struct {
		name string
		h    Handler
		cfg  Config
		want string
	}{
		{"nil handler", nil, Config{MaxConnections: 1, IdleTimeout: time.Second}, "handler must not be nil"},
		{"zero max connections", &recordingHandler{}, Config{IdleTimeout: time.Second}, "max-connections must be greater than zero"},
		{"zero idle timeout", &recordingHandler{}, Config{MaxConnections: 1}, "idle-timeout must be greater than zero"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, err := NewWithConfig("invalid address", tc.h, tc.cfg)
			if s != nil || err == nil || err.Error() != tc.want {
				t.Fatalf("NewWithConfig = %v, %v; want %q", s, err, tc.want)
			}
		})
	}
}

func TestCloseDrainsBusyConnectionsAndRejectsNewWork(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		listener := &closeRecordingListener{}
		idle, busy := &closeRecordingConn{}, &closeRecordingConn{}
		s := Server{listener: listener, conns: map[net.Conn]connectionState{idle: connectionIdle, busy: connectionBusy}, drained: make(chan struct{})}
		result := make(chan error, 1)
		go func() { result <- s.Close() }()
		synctest.Wait()
		if listener.calls != 1 || idle.calls != 1 || busy.calls != 0 {
			t.Errorf("during drain: listener=%d, idle=%d, busy=%d", listener.calls, idle.calls, busy.calls)
		}
		if s.setConnectionState(busy, connectionBusy) {
			t.Error("server admitted new work during shutdown")
		}
		select {
		case err := <-result:
			t.Fatalf("Close returned before drain: %v", err)
		default:
		}
		// Signal the same drain event the final connection handler sends.
		close(s.drained)
		if err := <-result; err != nil {
			t.Fatal(err)
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		if listener.calls != 1 || idle.calls != 1 || busy.calls != 0 {
			t.Fatal("repeated Close changed resource state")
		}
	})
}

func TestCloseForcesBusyConnectionsAtDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		listener := &closeRecordingListener{}
		busy := &closeRecordingConn{}
		s := Server{listener: listener, conns: map[net.Conn]connectionState{busy: connectionBusy}, drained: make(chan struct{})}
		started := time.Now()
		err := s.Close()
		if !errors.Is(err, context.DeadlineExceeded) || time.Since(started) != 10*time.Second {
			t.Fatalf("Close = %v after %v", err, time.Since(started))
		}
		if listener.calls != 1 || busy.calls != 1 || s.conns[busy] != connectionClosed {
			t.Fatalf("forced shutdown did not close the busy connection exactly once")
		}
	})
}
