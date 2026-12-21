package protocol

import (
	"encoding/binary"
	"io"
)

const maxFrameSize = 4 << 20

// ReadFrame reads a length-prefixed payload.
func ReadFrame(r io.Reader) ([]byte, error) {
	var header [4]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return nil, err
	}

	size := binary.BigEndian.Uint32(header[:])
	if size == 0 {
		return nil, ErrBadRequest
	}
	if size > maxFrameSize {
		return nil, ErrTooLarge
	}

	data := make([]byte, size)
	if _, err := io.ReadFull(r, data); err != nil {
		return nil, err
	}

	return data, nil
}

// WriteFrame writes a length-prefixed payload.
func WriteFrame(w io.Writer, data []byte) error {
	if len(data) == 0 {
		return ErrBadRequest
	}
	if len(data) > maxFrameSize {
		return ErrTooLarge
	}

	var header [4]byte
	binary.BigEndian.PutUint32(header[:], uint32(len(data)))
	if err := writeFull(w, header[:]); err != nil {
		return err
	}

	return writeFull(w, data)
}

func writeFull(w io.Writer, data []byte) error {
	for len(data) != 0 {
		n, err := w.Write(data)
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}

		data = data[n:]
	}

	return nil
}
