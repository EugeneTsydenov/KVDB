package transport

import (
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"time"
)

const MaxFrameSize = 4 * 1024 * 1024

// ReadFrame reads one payload using the same read deadline for the prefix and payload.
// A zero deadline clears the connection's read deadline.
func ReadFrame(conn net.Conn, deadline time.Time) ([]byte, error) {
	if err := conn.SetReadDeadline(deadline); err != nil {
		return nil, fmt.Errorf("set frame read deadline: %w", err)
	}

	var prefix [4]byte
	if _, err := io.ReadFull(conn, prefix[:]); err != nil {
		return nil, fmt.Errorf("read frame length: %w", err)
	}

	length := binary.BigEndian.Uint32(prefix[:])
	if length == 0 || length > MaxFrameSize {
		return nil, fmt.Errorf("frame length must be between 1 and %d bytes, got %d", MaxFrameSize, length)
	}

	payload := make([]byte, length)
	if _, err := io.ReadFull(conn, payload); err != nil {
		if err == io.EOF {
			err = io.ErrUnexpectedEOF
		}

		return nil, fmt.Errorf("read frame payload: %w", err)
	}

	return payload, nil
}
