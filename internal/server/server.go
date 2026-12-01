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
	Handle(packet []byte) ([]byte, error)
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
			log.Printf("invalid packet len: %d", n)

			continue
		}

		log.Printf("client request: %d %s", n, clientAddr)

		resp, err := s.handlePacket(buf[:n])
		if err != nil {
			log.Printf("handle error: %v", err)

			continue
		}

		if resp == nil {
			continue
		}

		writeN, err := s.conn.WriteToUDP(resp, clientAddr)
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return nil
			}

			log.Printf("write UDP: %v", err)

			continue
		}

		if writeN != len(resp) {
			log.Printf(
				"short UDP write: %d of %d bytes",
				writeN, len(resp),
			)
		}
	}
}

// handlePacket applies deduplication before executing a request.
//
//nolint:cyclop
func (s *Server) handlePacket(packet []byte) ([]byte, error) {
	req, err := protocol.DecodeRequest(packet)
	if err != nil {
		// Preserve the handler's protocol error handling.
		return s.h.Handle(packet)
	}

	result, cached, err := s.dedup.Register(req.Header, packet)
	if err != nil {
		if errors.Is(err, dedup.ErrCacheFull) {
			return protocol.EncodeResponse(protocol.Response{
				Header:  req.Header,
				Status:  protocol.StatusServerBusy,
				Message: "deduplication cache full",
			})
		}

		return nil, fmt.Errorf("register request: %w", err)
	}

	switch result {
	case dedup.Completed:
		// Return the original response without executing again.
		return cached, nil

	case dedup.InFlight:
		// The original request is still being processed.
		return nil, nil

	case dedup.Conflict:
		// Same request identity, different request contents.
		return protocol.EncodeResponse(protocol.Response{
			Header:  req.Header,
			Status:  protocol.StatusRequestConflict,
			Message: "request ID conflict",
		})

	case dedup.New:
		// Only new requests are allowed to reach the handler.

	default:
		return nil, errors.New("unknown deduplication result")
	}

	resp, err := s.h.Handle(packet)
	if err != nil {
		// Do not abort automatically: the operation might have
		// already modified the store.
		return nil, fmt.Errorf("execute request: %w", err)
	}
	if resp == nil {
		return nil, errors.New("handler returned nil response")
	}

	// Cache the response before sending it over UDP.
	if err := s.dedup.Complete(req.Header, resp); err != nil {
		return nil, fmt.Errorf("complete request: %w", err)
	}

	return resp, nil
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
