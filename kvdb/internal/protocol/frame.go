package protocol

import (
	"encoding/binary"
	"io"
	"net"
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
		if err == io.EOF {
			return nil, io.ErrUnexpectedEOF
		}

		return nil, err
	}

	return data, nil
}

// WriteFrame writes a length-prefixed payload.
func WriteFrame(w io.Writer, data []byte) error {
	header, err := frameHeader(len(data))
	if err != nil {
		return err
	}

	if err := writeFull(w, header[:]); err != nil {
		return err
	}

	return writeFull(w, data)
}

// WriteFrameBuffers writes a length-prefixed payload using vectored I/O when supported.
func WriteFrameBuffers(w io.Writer, data []byte) error {
	conn, ok := w.(*net.TCPConn)
	if !ok {
		return WriteFrame(w, data)
	}

	header, err := frameHeader(len(data))
	if err != nil {
		return err
	}

	buffers := net.Buffers{header[:], data}
	n, err := buffers.WriteTo(conn)
	if err != nil {
		return err
	}
	if n != int64(len(header)+len(data)) {
		return io.ErrShortWrite
	}

	return nil
}

func frameHeader(size int) ([4]byte, error) {
	var header [4]byte
	if size == 0 {
		return header, ErrBadRequest
	}
	if size > maxFrameSize {
		return header, ErrTooLarge
	}

	binary.BigEndian.PutUint32(header[:], uint32(size))

	return header, nil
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
