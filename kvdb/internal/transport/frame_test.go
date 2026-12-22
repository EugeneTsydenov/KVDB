package transport

import (
	"bytes"
	"errors"
	"io"
	"net"
	"testing"
	"testing/iotest"
	"time"
)

type frameConn struct {
	net.Conn
	reader      io.Reader
	deadline    time.Time
	deadlineErr error
	reads       int
}

func (c *frameConn) SetReadDeadline(deadline time.Time) error {
	c.deadline = deadline
	return c.deadlineErr
}
func (c *frameConn) Read(p []byte) (int, error) { c.reads++; return c.reader.Read(p) }

func TestReadFrameUsesOneDeadline(t *testing.T) {
	deadline := time.Unix(100, 0)
	conn := &frameConn{reader: iotest.OneByteReader(bytes.NewReader([]byte{0, 0, 0, 2, 255, 1, 0, 0, 0, 1, 7}))}
	for _, tc := range []struct {
		deadline time.Time
		want     []byte
	}{{deadline, []byte{255, 1}}, {time.Time{}, []byte{7}}} {
		payload, err := ReadFrame(conn, tc.deadline)
		if err != nil || conn.deadline != tc.deadline || !bytes.Equal(payload, tc.want) {
			t.Fatalf("frame = %x, %v, deadline=%v", payload, err, conn.deadline)
		}
	}
}

func TestReadFrameStopsOnTransportErrors(t *testing.T) {
	for _, tc := range []struct {
		name  string
		input []byte
		want  error
	}{{"no header", nil, io.EOF}, {"partial header", []byte{0}, io.ErrUnexpectedEOF}, {"missing payload", []byte{0, 0, 0, 2}, io.ErrUnexpectedEOF}} {
		t.Run(tc.name, func(t *testing.T) {
			conn := &frameConn{reader: bytes.NewReader(tc.input)}
			payload, err := ReadFrame(conn, time.Time{})
			if payload != nil || !errors.Is(err, tc.want) {
				t.Fatalf("got %x, %v; want nil, %v", payload, err, tc.want)
			}
		})
	}
	conn := &frameConn{deadlineErr: net.ErrClosed}
	if _, err := ReadFrame(conn, time.Time{}); !errors.Is(err, net.ErrClosed) || conn.reads != 0 {
		t.Fatalf("deadline error = %v, reads=%d", err, conn.reads)
	}
	for _, input := range [][]byte{{0, 0, 0, 0}, {0, 64, 0, 1}} {
		conn := &frameConn{reader: bytes.NewReader(input)}
		if frame, err := ReadFrame(conn, time.Time{}); err == nil || frame != nil || conn.reads != 1 {
			t.Errorf("invalid prefix %x: %x, %v, reads=%d", input, frame, err, conn.reads)
		}
	}
}
