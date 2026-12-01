package server

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"sync"

	"kvdb/internal/dedup"
	"kvdb/internal/protocol"
)

type Handler interface {
	Handle(req protocol.Request) protocol.Response
}

type Deduplicator interface {
	Register(
		header protocol.Header,
		request []byte,
	) (dedup.Result, []byte, error)

	Complete(
		header protocol.Header,
		response []byte,
	) error
}

type Server struct {
	conn      *net.UDPConn
	h         Handler
	dedup     Deduplicator
	closeOnce sync.Once
	closeErr  error
}

func New(addr string, h Handler, d Deduplicator) (*Server, error) {
	if h == nil {
		return nil, errors.New("handler must not be nil")
	}
	if d == nil {
		return nil, errors.New("deduplicator must not be nil")
	}

	uAddr, err := net.ResolveUDPAddr("udp", addr)
	if err != nil {
		return nil, fmt.Errorf("resolve UDP address: %w", err)
	}

	conn, err := net.ListenUDP("udp", uAddr)
	if err != nil {
		return nil, fmt.Errorf("listen UDP: %w", err)
	}

	return &Server{
		conn:  conn,
		h:     h,
		dedup: d,
	}, nil
}

// Serve receives UDP requests and sends responses.
//
//nolint:cyclop
func (s *Server) Serve(ctx context.Context) error {
	done := make(chan struct{})
	defer close(done)

	go func() {
		select {
		case <-ctx.Done():
			_ = s.Close()
		case <-done:
		}
	}()

	buf := make([]byte, protocol.MaxPacketSize+1)

	for {
		n, clientAddr, err := s.conn.ReadFromUDP(buf)
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return nil
			}

			return fmt.Errorf("read UDP: %w", err)
		}

		if n == 0 || n > protocol.MaxPacketSize {
			log.Printf("invalid UDP packet length: %d", n)

			continue
		}

		resp, err := s.handlePacket(buf[:n])
		if err != nil {
			log.Printf("handle packet: %v", err)

			continue
		}

		if resp == nil {
			continue
		}

		n, err = s.conn.WriteToUDP(resp, clientAddr)
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return nil
			}

			log.Printf("write UDP: %v", err)

			continue
		}

		if n != len(resp) {
			log.Printf("short UDP write: %d of %d bytes", n, len(resp))
		}
	}
}

// handlePacket validates and deduplicates a request before execution.
//
//nolint:cyclop
func (s *Server) handlePacket(packet []byte) ([]byte, error) {
	req, err := protocol.DecodeRequest(packet)
	if err != nil {
		return handleDecodeError(packet, err)
	}

	result, cached, err := s.dedup.Register(req.Header, packet)
	if err != nil {
		if errors.Is(err, dedup.ErrCacheFull) {
			return encodeError(req.Header, protocol.StatusServerBusy, "deduplication cache full")
		}

		return nil, fmt.Errorf("register request: %w", err)
	}

	switch result {
	case dedup.Completed:
		return cached, nil

	case dedup.InFlight:
		return nil, nil

	case dedup.Conflict:
		return encodeError(req.Header, protocol.StatusRequestConflict, "request ID conflict")

	case dedup.New:
		// The request can be executed.

	default:
		return nil, fmt.Errorf("unknown deduplication result: %d", result)
	}

	response := s.h.Handle(req)

	// The response must reference the original request.
	response.Header = req.Header

	resp, err := protocol.EncodeResponse(response)
	if err != nil {
		log.Printf("encode response: %v", err)

		resp, err = encodeError(req.Header, protocol.StatusInternalError, "internal server error")
		if err != nil {
			return nil, fmt.Errorf("encode internal error response: %w", err)
		}
	}

	// Cache the response before sending it over UDP.
	if err := s.dedup.Complete(req.Header, resp); err != nil {
		return nil, fmt.Errorf("complete request: %w", err)
	}

	return resp, nil
}

// encodeError creates a protocol error response with a required message.
func encodeError(
	header protocol.Header,
	status protocol.Status,
	message string,
) ([]byte, error) {
	return protocol.EncodeResponse(protocol.Response{
		Header:  header,
		Status:  status,
		Message: message,
	})
}

// handleDecodeError converts recoverable protocol errors into responses.
func handleDecodeError(packet []byte, decodeErr error) ([]byte, error) {
	if !protocol.ShouldReply(decodeErr) {
		return nil, nil
	}

	header, err := protocol.DecodeHeader(packet)
	if err != nil {
		return nil, nil
	}

	return encodeError(header, protocol.StatusOf(decodeErr), decodeErr.Error())
}

// Close releases the server's UDP socket.
func (s *Server) Close() error {
	s.closeOnce.Do(func() {
		if s.conn != nil {
			s.closeErr = s.conn.Close()
		}
	})

	return s.closeErr
}
