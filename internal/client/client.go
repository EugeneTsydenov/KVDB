package client

import (
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"sync"
	"time"

	"kvdb/internal/protocol"
)

const (
	DefaultTimeout = 1 * time.Second
	MaxAttempts    = 3
	AttemptTimeout = 200 * time.Millisecond
)

var (
	ErrRetriesExhausted = errors.New("retry attempts exhausted")
	ErrRequestTimeout   = errors.New("request deadline exceeded")
)

// Client communicates with KVDB over UDP.
type Client struct {
	conn     *net.UDPConn
	timeout  time.Duration
	mu       sync.Mutex
	clientID uint64
	nextID   uint64
	sequence uint32
}

// New creates a UDP client connected to the given server address.
func New(addr string, timeout time.Duration) (*Client, error) {
	if timeout <= 0 {
		return nil, errors.New("timeout must be positive")
	}

	udpAddr, err := net.ResolveUDPAddr("udp", addr)
	if err != nil {
		return nil, fmt.Errorf("resolve UDP address: %w", err)
	}
	clientID, err := newClientID()
	if err != nil {
		return nil, err
	}

	conn, err := net.DialUDP("udp", nil, udpAddr)
	if err != nil {
		return nil, fmt.Errorf("dial UDP: %w", err)
	}

	c := &Client{
		conn:     conn,
		timeout:  timeout,
		clientID: clientID,
	}

	return c, nil
}

// Do sends one request and waits for its response.
// Requests sharing one Client are executed sequentially.
//
//nolint:cyclop,funlen,gocognit
func (c *Client) Do(req protocol.Request) (protocol.Response, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.sequence == ^uint32(0) || c.nextID == ^uint64(0) {
		id, err := newClientID()
		if err != nil {
			return protocol.Response{}, err
		}
		c.clientID, c.nextID, c.sequence = id, 0, 0
	}

	c.nextID++
	c.sequence++

	req.Header.ClientID = c.clientID
	req.Header.RequestID = c.nextID
	req.Header.Sequence = c.sequence

	// Encode only once: retries must send identical bytes.
	packet, err := protocol.EncodeRequest(req)
	if err != nil {
		return protocol.Response{}, fmt.Errorf("encode request: %w", err)
	}

	totalDeadline := time.Now().Add(c.timeout)
	buf := make([]byte, protocol.MaxPacketSize+1)

	for range MaxAttempts {
		if !time.Now().Before(totalDeadline) {
			return protocol.Response{}, ErrRequestTimeout
		}

		attemptDeadline := time.Now().Add(AttemptTimeout)
		if attemptDeadline.After(totalDeadline) {
			attemptDeadline = totalDeadline
		}

		if err := c.conn.SetDeadline(attemptDeadline); err != nil {
			return protocol.Response{}, fmt.Errorf("set deadline: %w", err)
		}

		// Send the same serialized packet on every attempt.
		n, err := c.conn.Write(packet)
		if err != nil {
			return protocol.Response{}, fmt.Errorf("send request: %w", err)
		}
		if n != len(packet) {
			return protocol.Response{}, fmt.Errorf(
				"short UDP write: %d of %d bytes", n, len(packet),
			)
		}

		// Wait for a matching final response.
		for {
			n, err := c.conn.Read(buf)
			if err != nil {
				if errors.Is(err, net.ErrClosed) {
					return protocol.Response{}, fmt.Errorf(
						"client closed: %w", err,
					)
				}

				var netErr net.Error
				if errors.As(err, &netErr) && netErr.Timeout() {
					// Current attempt expired.
					break
				}

				return protocol.Response{}, fmt.Errorf(
					"read response: %w", err,
				)
			}

			if n > protocol.MaxPacketSize {
				continue
			}

			resp, err := protocol.DecodeResponse(buf[:n])
			if err != nil {
				continue
			}

			if resp.Header != req.Header {
				continue
			}
			if (req.Header.Op == protocol.OpBatch || req.Header.Op == protocol.OpTx) &&
				resp.Status == protocol.StatusOK &&
				!matchesBatchResults(req.BatchItems, resp.BatchResults) {
				continue
			}

			// Any valid final response completes the request,
			// including NOT_FOUND, NOT_SET or other error statuses.
			return resp, nil
		}
	}

	if !time.Now().Before(totalDeadline) {
		return protocol.Response{}, ErrRequestTimeout
	}

	return protocol.Response{}, ErrRetriesExhausted
}

// DecodeResponse validates each result against its declared operation.
// Matching those operations by position ties the validated results to the request.
func matchesBatchResults(items []protocol.BatchItem, results []protocol.BatchResult) bool {
	if len(items) != len(results) {
		return false
	}

	for i, item := range items {
		if item.Op != results[i].Op {
			return false
		}
	}

	return true
}

func newClientID() (uint64, error) {
	for {
		var data [8]byte
		if _, err := rand.Read(data[:]); err != nil {
			return 0, fmt.Errorf("generate client ID: %w", err)
		}
		if id := binary.LittleEndian.Uint64(data[:]); id != 0 {
			return id, nil
		}
	}
}

// Close releases the client's UDP socket.
func (c *Client) Close() error {
	return c.conn.Close()
}
