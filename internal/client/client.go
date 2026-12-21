package client

import (
	"errors"
	"fmt"
	"math"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"kvdb/internal/protocol"
)

const DefaultTimeout = time.Second

var ErrRequestTimeout = errors.New("request deadline exceeded")

// Client communicates with KVDB over one TCP connection.
type Client struct {
	conn    net.Conn
	timeout time.Duration

	mu     sync.Mutex
	nextID uint64
	closed atomic.Bool
}

// New connects a TCP client to the given server address.
func New(addr string, timeout time.Duration) (*Client, error) {
	if timeout <= 0 {
		return nil, errors.New("timeout must be positive")
	}

	conn, err := net.DialTimeout("tcp", addr, timeout)
	if err != nil {
		return nil, fmt.Errorf("dial TCP: %w", err)
	}

	return &Client{
		conn:    conn,
		timeout: timeout,
	}, nil
}

// Do sends one request packet and waits for its response.
//
//nolint:cyclop
func (c *Client) Do(packet protocol.Packet) (protocol.Response, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.closed.Load() {
		return protocol.Response{}, net.ErrClosed
	}
	if packet.Request == nil || packet.Response != nil {
		return protocol.Response{}, protocol.ErrBadRequest
	}
	if c.nextID == math.MaxUint64 {
		return protocol.Response{}, errors.New("request ID exhausted")
	}
	c.nextID++
	packet.RequestID = c.nextID

	wirePacket, err := packet.ToPbPacket()
	if err != nil {
		return protocol.Response{}, err
	}
	if err := protocol.ValidatePacket(wirePacket); err != nil {
		return protocol.Response{}, err
	}
	data, err := protocol.Encode(wirePacket)
	if err != nil {
		return protocol.Response{}, fmt.Errorf("encode request: %w", err)
	}

	if c.closed.Load() {
		return protocol.Response{}, net.ErrClosed
	}
	if err := c.conn.SetDeadline(time.Now().Add(c.timeout)); err != nil {
		return c.failRequest(fmt.Errorf("set deadline: %w", err))
	}
	if err := protocol.WriteFrame(c.conn, data); err != nil {
		return c.failRequest(fmt.Errorf("write request frame: %w", err))
	}

	resp, err := c.readResponse(packet)
	if err != nil {
		return c.failRequest(err)
	}

	return resp, nil
}

//nolint:cyclop
func (c *Client) readResponse(request protocol.Packet) (protocol.Response, error) {
	data, err := protocol.ReadFrame(c.conn)
	if err != nil {
		return protocol.Response{}, fmt.Errorf("read response frame: %w", err)
	}
	packet, err := protocol.Decode(data)
	if err != nil {
		return protocol.Response{}, fmt.Errorf("decode response: %w", err)
	}
	body := packet.GetResponse()
	if body == nil {
		return protocol.Response{}, fmt.Errorf("expected response body: %w", protocol.ErrBadRequest)
	}
	if err := protocol.ValidatePacket(packet); err != nil {
		return protocol.Response{}, fmt.Errorf("validate response: %w", err)
	}
	if packet.GetRequestId() != request.RequestID || packet.GetOp() != request.Op.ToPbOperation() {
		return protocol.Response{}, fmt.Errorf(
			"response ID or operation does not match request: %w",
			protocol.ErrBadRequest,
		)
	}

	resp, err := protocol.ResponseFromPb(body)
	if err != nil {
		return protocol.Response{}, fmt.Errorf("map response: %w", err)
	}
	if request.Op == protocol.OpBatch && resp.Status == protocol.StatusOK &&
		!matchesBatchResults(request.Request.BatchItems, resp.BatchResults) {
		return protocol.Response{}, fmt.Errorf("BATCH results do not match request: %w", protocol.ErrBadRequest)
	}

	return resp, nil
}

func (c *Client) failRequest(err error) (protocol.Response, error) {
	_ = c.Close()
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return protocol.Response{}, ErrRequestTimeout
	}

	return protocol.Response{}, err
}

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

// Close releases the TCP connection and interrupts any pending request.
func (c *Client) Close() error {
	if c.closed.Swap(true) {
		return nil
	}

	return c.conn.Close()
}
