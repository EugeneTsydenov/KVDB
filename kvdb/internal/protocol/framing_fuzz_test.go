package protocol

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"testing"
)

type fuzzChunks struct {
	r     *bytes.Reader
	width int
	read  int
}

func (r *fuzzChunks) Read(p []byte) (int, error) {
	n, err := r.r.Read(p[:min(len(p), r.width)])
	r.read += n
	return n, err
}

func FuzzReadFrame(f *testing.F) {
	for _, wire := range [][]byte{nil, {0}, {0, 0, 0, 0}, {0, 64, 0, 1}, {255, 255, 255, 255}, {0, 0, 0, 2}, {0, 0, 0, 2, 1}, {0, 0, 0, 1, 1, 0, 0, 0, 1, 2}} {
		f.Add(wire, uint8(2))
	}
	f.Fuzz(func(t *testing.T, wire []byte, chunk uint8) {
		if len(wire) > 64<<10 {
			return
		}
		r := &fuzzChunks{r: bytes.NewReader(wire), width: 1 + int(chunk)}
		at := 0
		for range 64 {
			got, err := ReadFrame(r)
			remaining := wire[at:]
			var expected error
			consumed := min(len(remaining), 4)
			switch {
			case len(remaining) == 0:
				expected = io.EOF
			case len(remaining) < 4:
				expected = io.ErrUnexpectedEOF
			default:
				size := uint64(binary.BigEndian.Uint32(remaining))
				switch {
				case size == 0:
					expected = ErrBadRequest
				case size > 4<<20:
					expected = ErrTooLarge
				case size > uint64(len(remaining)-4):
					expected = io.ErrUnexpectedEOF
					consumed = len(remaining)
				default:
					consumed += int(size)
				}
			}
			if r.read != at+consumed || !errors.Is(err, expected) {
				t.Fatalf("offset %d: read=%d error=%v, want %d %v", at, r.read, err, at+consumed, expected)
			}
			if expected != nil {
				if got != nil {
					t.Fatalf("invalid frame returned %d bytes", len(got))
				}
				return
			}
			if !bytes.Equal(got, remaining[4:consumed]) {
				t.Fatal("payload differs")
			}
			at += consumed
		}
	})
}

func FuzzFrameRoundTrip(f *testing.F) {
	f.Add([]byte("payload"), uint8(2))
	f.Add([]byte{0, 255}, uint8(0))
	f.Add([]byte{}, uint8(7))
	// Expand the small input deterministically to exercise the exact 4 MiB boundary.
	f.Add([]byte{1, 2, 3}, uint8(255))
	f.Fuzz(func(t *testing.T, payload []byte, chunk uint8) {
		if len(payload) > 64<<10 {
			return
		}
		if chunk == 255 && len(payload) > 0 {
			large := make([]byte, 4<<20)
			n := copy(large, payload)
			for n < len(large) {
				n += copy(large[n:], large[:n])
			}
			payload = large
		}
		var wire bytes.Buffer
		err := WriteFrame(&wire, payload)
		if len(payload) == 0 {
			if !errors.Is(err, ErrBadRequest) || wire.Len() != 0 {
				t.Fatalf("empty frame: %v, %d bytes written", err, wire.Len())
			}
			return
		}
		if err != nil {
			t.Fatal(err)
		}
		if len(payload) > 64<<10 {
			chunk = 127
		}
		r := &fuzzChunks{r: bytes.NewReader(wire.Bytes()), width: 1 + int(chunk)}
		got, err := ReadFrame(r)
		if err != nil || !bytes.Equal(got, payload) || r.r.Len() != 0 {
			t.Fatalf("round trip: %v, length %d, want %d", err, len(got), len(payload))
		}
	})
}

func TestOversizedFrameAllocatesAtMostHeader(t *testing.T) {
	wire := []byte{0, 64, 0, 1}
	var reader bytes.Reader
	allocations := testing.AllocsPerRun(25, func() {
		reader.Reset(wire)
		if got, err := ReadFrame(&reader); got != nil || !errors.Is(err, ErrTooLarge) {
			t.Fatalf("oversized frame: payload length %d, error %v", len(got), err)
		}
	})
	if allocations > 1 {
		t.Fatalf("oversized frame allocated %.1f objects; expected at most the header", allocations)
	}
}
