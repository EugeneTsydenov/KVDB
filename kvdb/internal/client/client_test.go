package client

import (
	"bytes"
	"errors"
	"io"
	"math"
	"net"
	"os"
	"slices"
	"testing"
	"time"

	"kvdb/internal/protocol"
)

type scriptedConn struct {
	net.Conn
	input       bytes.Buffer
	output      bytes.Buffer
	deadlines   []time.Time
	readErr     error
	writeErr    error
	deadlineErr error
	closes      int
}

func (c *scriptedConn) Read(p []byte) (int, error) {
	if c.readErr != nil {
		return 0, c.readErr
	}
	return c.input.Read(p)
}
func (c *scriptedConn) Write(p []byte) (int, error) {
	if c.writeErr != nil {
		return 0, c.writeErr
	}
	return c.output.Write(p)
}
func (c *scriptedConn) SetDeadline(deadline time.Time) error {
	c.deadlines = append(c.deadlines, deadline)
	return c.deadlineErr
}
func (c *scriptedConn) Close() error { c.closes++; return nil }

func appendResponse(t *testing.T, c *scriptedConn, packet protocol.Packet) {
	t.Helper()
	p, err := packet.ToPbPacket()
	if err != nil {
		t.Fatal(err)
	}
	encoded, err := protocol.Encode(p)
	if err != nil {
		t.Fatal(err)
	}
	if err := protocol.WriteFrame(&c.input, encoded); err != nil {
		t.Fatal(err)
	}
}

func getRequest() protocol.Packet {
	return protocol.Packet{Op: protocol.OpGet, Request: &protocol.Request{Key: []byte("key")}}
}

func TestDoCorrelatesResponsesAndPassesInvalidArgumentsToServer(t *testing.T) {
	wire := &scriptedConn{}
	c := Client{conn: wire, timeout: time.Second}
	t.Cleanup(func() { _ = c.Close() })
	for _, tc := range []struct {
		id     uint64
		key    []byte
		status protocol.Status
	}{
		{1, []byte("key"), protocol.StatusOK}, {2, nil, protocol.StatusInvalidArgument}, {3, []byte("missing"), protocol.StatusNotFound},
	} {
		req := getRequest()
		req.RequestID = 999
		req.Request.Key = tc.key
		resp := protocol.Response{Status: tc.status}
		if tc.status == protocol.StatusOK {
			resp.Value = []byte{0, 255}
		}
		appendResponse(t, wire, protocol.Packet{Op: req.Op, RequestID: tc.id, Response: &resp})
		before := time.Now()
		got, err := c.Do(req)
		if err != nil || got.Status != tc.status || !bytes.Equal(resp.Value, got.Value) {
			t.Fatalf("Do = %+v, %v; want %+v", got, err, resp)
		}
		if len(wire.deadlines) != int(tc.id) || wire.deadlines[tc.id-1].Before(before.Add(c.timeout)) || wire.deadlines[tc.id-1].After(time.Now().Add(c.timeout)) {
			t.Fatalf("wrong deadline set: %v", wire.deadlines)
		}
		frame, err := protocol.ReadFrame(&wire.output)
		if err != nil {
			t.Fatal(err)
		}
		packet, err := protocol.Decode(frame)
		if err != nil {
			t.Fatal(err)
		}
		if packet.GetRequestId() != tc.id || packet.GetOp() != req.Op.ToPbOperation() || packet.GetRequest() == nil || !bytes.Equal(packet.GetRequest().GetKey(), tc.key) {
			t.Fatalf("unexpected request on wire: %v", packet)
		}
	}
	if wire.closes != 0 {
		t.Fatal("normal server response closed the connection")
	}
}

func TestDoClosesOnBadResponse(t *testing.T) {
	get := getRequest()
	batch := protocol.Packet{Op: protocol.OpBatch, Request: &protocol.Request{BatchItems: []protocol.BatchItem{{Op: protocol.OpGet, Key: []byte("one")}, {Op: protocol.OpDel, Key: []byte("two")}}}}
	getResult := protocol.BatchResult{Op: protocol.OpGet, Status: protocol.StatusOK}
	delResult := protocol.BatchResult{Op: protocol.OpDel, Status: protocol.StatusOK}
	ok := &protocol.Response{Status: protocol.StatusOK}
	for _, tc := range []struct {
		name        string
		req, resp   protocol.Packet
		invalidWire bool
		want        error
	}{
		{"wrong ID", get, protocol.Packet{Op: protocol.OpGet, RequestID: 2, Response: ok}, false, protocol.ErrBadRequest},
		{"wrong operation", get, protocol.Packet{Op: protocol.OpPing, RequestID: 1, Response: ok}, false, protocol.ErrBadRequest},
		{"request body", get, protocol.Packet{Op: protocol.OpGet, RequestID: 1, Request: get.Request}, false, protocol.ErrBadRequest},
		{"invalid status", get, protocol.Packet{Op: protocol.OpGet, RequestID: 1, Response: &protocol.Response{}}, false, protocol.ErrInvalidArgument},
		{"BATCH wrong count", batch, protocol.Packet{Op: protocol.OpBatch, RequestID: 1, Response: &protocol.Response{Status: protocol.StatusOK, BatchResults: []protocol.BatchResult{getResult}}}, false, protocol.ErrBadRequest},
		{"BATCH wrong order", batch, protocol.Packet{Op: protocol.OpBatch, RequestID: 1, Response: &protocol.Response{Status: protocol.StatusOK, BatchResults: []protocol.BatchResult{delResult, getResult}}}, false, protocol.ErrBadRequest},
		{"malformed protobuf", get, protocol.Packet{}, true, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wire := &scriptedConn{}
			if tc.invalidWire {
				if err := protocol.WriteFrame(&wire.input, []byte{0x80}); err != nil {
					t.Fatal(err)
				}
			} else {
				appendResponse(t, wire, tc.resp)
			}
			c := Client{conn: wire, timeout: time.Second}
			if _, err := c.Do(tc.req); err == nil || tc.want != nil && !errors.Is(err, tc.want) {
				t.Fatalf("Do = %v, want error %v", err, tc.want)
			}
			assertClosedClient(t, &c, wire)
		})
	}
}

func TestDoTransportErrorsAndRequestGuards(t *testing.T) {
	for _, tc := range []struct {
		name string
		wire *scriptedConn
		want error
	}{
		{"set deadline", &scriptedConn{deadlineErr: net.ErrClosed}, net.ErrClosed},
		{"write timeout", &scriptedConn{writeErr: os.ErrDeadlineExceeded}, ErrRequestTimeout},
		{"read timeout", &scriptedConn{readErr: os.ErrDeadlineExceeded}, ErrRequestTimeout},
		{"peer EOF", &scriptedConn{}, io.EOF},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := Client{conn: tc.wire, timeout: time.Second}
			if _, err := c.Do(getRequest()); !errors.Is(err, tc.want) {
				t.Fatalf("Do = %v; want %v", err, tc.want)
			}
			assertClosedClient(t, &c, tc.wire)
		})
	}
	t.Run("request guards", func(t *testing.T) {
		wire := &scriptedConn{}
		c := Client{conn: wire, timeout: time.Second, nextID: math.MaxUint64}
		if _, err := c.Do(protocol.Packet{Response: &protocol.Response{}}); !errors.Is(err, protocol.ErrBadRequest) {
			t.Fatalf("response only = %v", err)
		}
		if _, err := c.Do(getRequest()); err == nil || c.nextID != math.MaxUint64 {
			t.Fatalf("exhaustion = %v, next ID %d", err, c.nextID)
		}
		if len(wire.deadlines) != 0 || wire.output.Len() != 0 || wire.closes != 0 {
			t.Fatal("request rejected locally touched the connection")
		}
		if _, err := New("", 0); err == nil {
			t.Fatal("New accepted a nonpositive timeout")
		}
	})
}

func assertClosedClient(t *testing.T, c *Client, wire *scriptedConn) {
	t.Helper()
	if _, err := c.Do(getRequest()); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("next Do = %v, want net.ErrClosed", err)
	}
	if err := c.Close(); err != nil || wire.closes != 1 {
		t.Fatalf("repeat Close = %v, underlying closes %d", err, wire.closes)
	}
}

func TestDoAcceptsOrderedBatchResultsAndBatchLevelError(t *testing.T) {
	wire := &scriptedConn{}
	c := Client{conn: wire, timeout: time.Second}
	t.Cleanup(func() { _ = c.Close() })
	req := protocol.Packet{Op: protocol.OpBatch, Request: &protocol.Request{BatchItems: []protocol.BatchItem{
		{Op: protocol.OpGet, Key: []byte("key")}, {Op: protocol.OpDel, Key: []byte("key")},
	}}}
	responses := []protocol.Response{
		{Status: protocol.StatusInvalidArgument},
		{Status: protocol.StatusOK, BatchResults: []protocol.BatchResult{{Op: protocol.OpGet, Status: protocol.StatusNotFound}, {Op: protocol.OpDel, Status: protocol.StatusOK}}},
	}
	for i, want := range responses {
		appendResponse(t, wire, protocol.Packet{Op: protocol.OpBatch, RequestID: uint64(i + 1), Response: &want})
		got, err := c.Do(req)
		if err != nil || got.Status != want.Status || !slices.EqualFunc(got.BatchResults, want.BatchResults, func(a, b protocol.BatchResult) bool {
			return a.Op == b.Op && a.Status == b.Status && a.Deleted == b.Deleted
		}) {
			t.Fatalf("BATCH = %+v, %v; want %+v", got, err, want)
		}
	}
	if wire.closes != 0 {
		t.Fatal("valid BATCH response closed connection")
	}
}
