package server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"sync"
	"time"

	"kvdb/internal/protocol"
	"kvdb/internal/protocol/pb"
)

const (
	DefaultMaxConnections = 1000
	DefaultIdleTimeout    = 5 * time.Minute
	shutdownTimeout       = 10 * time.Second
)

type Config struct {
	MaxConnections int
	IdleTimeout    time.Duration
}

type Handler interface {
	Handle(packet protocol.Packet) protocol.Response
	ExecuteTransaction(queue []protocol.Packet) protocol.Response
}

type connectionState uint8

const (
	connectionIdle connectionState = iota
	connectionBusy
	connectionClosed
)

type Server struct {
	listener net.Listener
	h        Handler
	config   Config

	mu        sync.Mutex
	conns     map[net.Conn]connectionState
	closed    bool
	drained   chan struct{}
	wg        sync.WaitGroup
	closeOnce sync.Once
	closeErr  error
}

func New(addr string, h Handler) (*Server, error) {
	return NewWithConfig(addr, h, Config{
		MaxConnections: DefaultMaxConnections,
		IdleTimeout:    DefaultIdleTimeout,
	})
}

func NewWithConfig(addr string, h Handler, config Config) (*Server, error) {
	if h == nil {
		return nil, errors.New("handler must not be nil")
	}
	if config.MaxConnections <= 0 {
		return nil, errors.New("max-connections must be greater than zero")
	}
	if config.IdleTimeout <= 0 {
		return nil, errors.New("idle-timeout must be greater than zero")
	}

	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("listen TCP: %w", err)
	}

	return &Server{
		listener: listener,
		h:        h,
		config:   config,
		conns:    make(map[net.Conn]connectionState),
		drained:  make(chan struct{}),
	}, nil
}

// Serve accepts TCP connections until the context is canceled or the server is closed.
func (s *Server) Serve(ctx context.Context) (serveErr error) {
	if ctx.Err() != nil {
		return s.Close()
	}

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()

		return nil
	}
	s.wg.Add(1)
	s.mu.Unlock()

	stop := context.AfterFunc(ctx, func() {
		_ = s.Close()
	})
	defer stop()
	defer func() {
		// Release the accept loop before Close waits for it.
		s.wg.Done()
		serveErr = errors.Join(serveErr, s.Close())
	}()

	for {
		conn, err := s.listener.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return nil
			}

			return fmt.Errorf("accept TCP connection: %w", err)
		}

		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			_ = conn.Close()

			return nil
		}
		if len(s.conns) >= s.config.MaxConnections {
			s.mu.Unlock()
			_ = conn.Close()

			continue
		}
		s.conns[conn] = connectionIdle
		s.wg.Add(1)
		s.mu.Unlock()

		go s.handleConnection(conn)
	}
}

//nolint:cyclop,funlen
func (s *Server) handleConnection(conn net.Conn) {
	defer s.wg.Done()
	defer func() {
		s.mu.Lock()
		if s.conns[conn] != connectionClosed {
			_ = conn.Close()
		}
		delete(s.conns, conn)
		if s.closed && len(s.conns) == 0 {
			close(s.drained)
		}
		s.mu.Unlock()
	}()

	tx := TxSession{}
	for {
		if !s.setConnectionState(conn, connectionIdle) {
			return
		}
		if err := conn.SetReadDeadline(time.Now().Add(s.config.IdleTimeout)); err != nil {
			return
		}

		data, err := protocol.ReadFrame(conn)
		if err != nil {
			if !errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed) &&
				!errors.Is(err, os.ErrDeadlineExceeded) {
				log.Printf("read TCP frame: %v", err)
			}

			return
		}

		packet, err := protocol.Decode(data)
		if err != nil {
			log.Printf("decode TCP packet: %v", err)

			continue
		}
		// A zero request ID cannot correlate an error response.
		if packet.GetRequestId() == 0 {
			continue
		}
		if !s.setConnectionState(conn, connectionBusy) {
			return
		}

		response := s.handlePacket(packet, &tx)
		data, err = protocol.Encode(&pb.Packet{
			RequestId: packet.GetRequestId(),
			Op:        packet.GetOp(),
			Body:      &pb.Packet_Response{Response: response},
		})
		if err != nil {
			log.Printf("encode TCP response: %v", err)

			return
		}
		if err := protocol.WriteFrameBuffers(conn, data); err != nil {
			if !errors.Is(err, net.ErrClosed) {
				log.Printf("write TCP frame: %v", err)
			}

			return
		}
	}
}

// Request admission and the start of shutdown are serialized by mu.
func (s *Server) setConnectionState(conn net.Conn, state connectionState) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return false
	}
	s.conns[conn] = state

	return true
}

//nolint:cyclop
func (s *Server) handlePacket(packet *pb.Packet, tx *TxSession) *pb.Response {
	if _, ok := packet.GetBody().(*pb.Packet_Request); !ok {
		return errorResponse(protocol.ErrBadRequest)
	}

	// ValidatePacket reports unknown opcodes, which map to OpUnspecified here.
	op, _ := protocol.OpCodeFromPb(packet.GetOp())
	if err := protocol.ValidatePacket(packet); err != nil {
		if tx.Active && op != protocol.OpExec && op != protocol.OpDiscard {
			tx.Dirty = true
		}

		return errorResponse(err)
	}

	requestPacket, err := protocol.PacketFromPb(packet)
	if err != nil {
		return errorResponse(err)
	}

	switch op {
	case protocol.OpMulti:
		if err := tx.Multi(); err != nil {
			return errorResponse(err)
		}

		return &pb.Response{Status: protocol.StatusOK.ToPbStatus()}
	case protocol.OpDiscard:
		if err := tx.Discard(); err != nil {
			return errorResponse(err)
		}

		return &pb.Response{Status: protocol.StatusOK.ToPbStatus()}
	case protocol.OpExec:
		if !tx.Active {
			return errorResponse(protocol.ErrInvalidArgument)
		}
		if tx.Dirty {
			tx.Reset()

			return &pb.Response{
				Status:  protocol.StatusExecAbort.ToPbStatus(),
				Message: "transaction aborted due to previous errors",
			}
		}

		response := s.h.ExecuteTransaction(tx.Queue)
		tx.Reset()

		return response.ToPbResponse()
	}

	if tx.Active {
		if err := tx.Enqueue(requestPacket); err != nil {
			return errorResponse(err)
		}

		return &pb.Response{Status: protocol.StatusQueued.ToPbStatus()}
	}

	return s.h.Handle(requestPacket).ToPbResponse()
}

func errorResponse(err error) *pb.Response {
	return &pb.Response{
		Status:  protocol.StatusOf(err).ToPbStatus(),
		Message: err.Error(),
	}
}

// Close stops accepting connections and gives in-flight requests up to ten seconds to finish.
func (s *Server) Close() error {
	s.closeOnce.Do(func() {
		s.mu.Lock()
		s.closed = true
		timer := time.NewTimer(shutdownTimeout)
		defer timer.Stop()

		s.closeErr = s.listener.Close()
		for conn, state := range s.conns {
			if state == connectionIdle {
				_ = conn.Close()
				s.conns[conn] = connectionClosed
			}
		}
		if len(s.conns) == 0 {
			close(s.drained)
		}
		s.mu.Unlock()

		select {
		case <-s.drained:
			s.wg.Wait()
		case <-timer.C:
			s.mu.Lock()
			for conn, state := range s.conns {
				if state != connectionClosed {
					_ = conn.Close()
					s.conns[conn] = connectionClosed
				}
			}
			s.mu.Unlock()
			s.closeErr = errors.Join(s.closeErr,
				fmt.Errorf("graceful shutdown: %w", context.DeadlineExceeded))
		}
	})

	return s.closeErr
}
