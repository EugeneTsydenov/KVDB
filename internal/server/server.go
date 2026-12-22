package server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"sync"

	"kvdb/internal/protocol"
	"kvdb/internal/protocol/pb"
)

type Handler interface {
	Handle(packet protocol.Packet) protocol.Response
	ExecuteTransaction(queue []protocol.Packet) protocol.Response
}

type Server struct {
	listener net.Listener
	h        Handler

	mu        sync.Mutex
	conns     map[net.Conn]struct{}
	closed    bool
	wg        sync.WaitGroup
	closeOnce sync.Once
	closeErr  error
}

func New(addr string, h Handler) (*Server, error) {
	if h == nil {
		return nil, errors.New("handler must not be nil")
	}

	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("listen TCP: %w", err)
	}

	return &Server{
		listener: listener,
		h:        h,
		conns:    make(map[net.Conn]struct{}),
	}, nil
}

// Serve accepts TCP connections until the context is canceled or the server is closed.
func (s *Server) Serve(ctx context.Context) error {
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
		_ = s.Close()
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
		s.conns[conn] = struct{}{}
		s.wg.Add(1)
		s.mu.Unlock()

		go func() {
			defer s.wg.Done()
			defer func() {
				s.mu.Lock()
				delete(s.conns, conn)
				s.mu.Unlock()
			}()

			s.handleConnection(conn)
		}()
	}
}

func (s *Server) handleConnection(conn net.Conn) {
	defer func() {
		_ = conn.Close()
	}()

	tx := TxSession{}
	for {
		data, err := protocol.ReadFrame(conn)
		if err != nil {
			if !errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed) {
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

		response := s.handlePacket(packet, &tx)
		log.Printf(
			"client=%s request_id=%d op=%s status=%s",
			conn.RemoteAddr(),
			packet.GetRequestId(),
			packet.GetOp(),
			response.GetStatus(),
		)

		data, err = protocol.Encode(&pb.Packet{
			RequestId: packet.GetRequestId(),
			Op:        packet.GetOp(),
			Body:      &pb.Packet_Response{Response: response},
		})
		if err != nil {
			log.Printf("encode TCP response: %v", err)

			return
		}
		if err := protocol.WriteFrame(conn, data); err != nil {
			if !errors.Is(err, net.ErrClosed) {
				log.Printf("write TCP frame: %v", err)
			}

			return
		}
	}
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

// Close stops accepting connections, closes active connections and waits for them to exit.
func (s *Server) Close() error {
	s.closeOnce.Do(func() {
		s.mu.Lock()
		s.closed = true
		s.closeErr = s.listener.Close()
		for conn := range s.conns {
			_ = conn.Close()
		}
		s.mu.Unlock()
	})

	s.wg.Wait()

	return s.closeErr
}
