package protocol

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"testing"
	"testing/iotest"
)

func TestReadFrameErrors(t *testing.T) {
	for _, tc := range []struct {
		name string
		wire []byte
		want error
	}{
		{"empty stream", nil, io.EOF},
		{"partial header", []byte{0, 0, 0}, io.ErrUnexpectedEOF},
		{"missing payload after complete header", []byte{0, 0, 0, 2}, io.ErrUnexpectedEOF},
		{"partial payload", []byte{0, 0, 0, 2, 7}, io.ErrUnexpectedEOF},
		{"zero length", []byte{0, 0, 0, 0}, ErrBadRequest},
		{"over limit", []byte{0, 64, 0, 1}, ErrTooLarge},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ReadFrame(iotest.OneByteReader(bytes.NewReader(tc.wire)))
			if got != nil || !errors.Is(err, tc.want) {
				t.Fatalf("ReadFrame = %x, %v; want nil, %v", got, err, tc.want)
			}
		})
	}
}

func TestFrameWriters(t *testing.T) {
	for _, tc := range []struct {
		name  string
		write func(io.Writer, []byte) error
	}{
		{"ordinary", WriteFrame}, {"vectored fallback", WriteFrameBuffers},
	} {
		t.Run(tc.name, func(t *testing.T) {
			payload := []byte{0, 255, 42}
			var dst shortFrameWriter
			for range 2 {
				if err := tc.write(&dst, payload); err != nil {
					t.Fatal(err)
				}
			}
			expected := []byte{0, 0, 0, 3, 0, 255, 42}
			if want := bytes.Repeat(expected, 2); !bytes.Equal(dst.Bytes(), want) {
				t.Fatalf("wire = %x, want %x", dst.Bytes(), want)
			}
			reader := iotest.OneByteReader(&dst)
			for range 2 {
				got, err := ReadFrame(reader)
				if err != nil || !bytes.Equal(got, payload) {
					t.Fatalf("payload = %x, %v", got, err)
				}
			}
			if _, err := ReadFrame(reader); !errors.Is(err, io.EOF) {
				t.Fatalf("after two frames = %v", err)
			}
			for _, tcErr := range []struct {
				size int
				want error
			}{{0, ErrBadRequest}, {4<<20 + 1, ErrTooLarge}} {
				if err := tc.write(&dst, make([]byte, tcErr.size)); !errors.Is(err, tcErr.want) || dst.Len() != 0 {
					t.Fatalf("size %d: error %v, bytes written %d", tcErr.size, err, dst.Len())
				}
			}
			if err := tc.write(frameWriterFunc(func([]byte) (int, error) { return 0, nil }), payload); !errors.Is(err, io.ErrShortWrite) {
				t.Fatalf("no progress = %v", err)
			}
			errWrite := errors.New("interrupted write")
			calls := 0
			writer := frameWriterFunc(func(p []byte) (int, error) {
				calls++
				if calls == 1 {
					return len(p), nil
				}
				return 1, errWrite
			})
			if err := tc.write(writer, payload); !errors.Is(err, errWrite) || calls != 2 {
				t.Fatalf("payload write error = %v after %d calls", err, calls)
			}
		})
	}
}

func TestFrameMaximumPayload(t *testing.T) {
	payload := make([]byte, 4<<20)
	payload[0], payload[len(payload)-1] = 1, 2
	var wire bytes.Buffer
	if err := WriteFrame(&wire, payload); err != nil {
		t.Fatal(err)
	}
	if got := binary.BigEndian.Uint32(wire.Bytes()[:4]); got != 4<<20 {
		t.Fatalf("wire size = %d", got)
	}
	got, err := ReadFrame(&wire)
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("payload length = %d, err = %v", len(got), err)
	}
}

func TestWriteFrameBuffersTCPChecksLengthBeforeIO(t *testing.T) {
	var conn net.TCPConn
	for _, tc := range []struct {
		size int
		want error
	}{{0, ErrBadRequest}, {4<<20 + 1, ErrTooLarge}} {
		if err := WriteFrameBuffers(&conn, make([]byte, tc.size)); !errors.Is(err, tc.want) {
			t.Fatalf("size %d: got %v, want %v", tc.size, err, tc.want)
		}
	}
	if err := WriteFrameBuffers(&conn, []byte{42}); err == nil {
		t.Fatal("writing to an uninitialized TCP connection should fail")
	}
}

type shortFrameWriter struct{ bytes.Buffer }

func (w *shortFrameWriter) Write(p []byte) (int, error) { return w.Buffer.Write(p[:min(2, len(p))]) }

type frameWriterFunc func([]byte) (int, error)

func (write frameWriterFunc) Write(p []byte) (int, error) { return write(p) }
