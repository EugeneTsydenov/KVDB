package server

import (
	"testing"

	"kvdb/internal/protocol"
	"kvdb/internal/protocol/pb"
)

type recordingHandler struct {
	ordinary     int
	transactions [][]protocol.Packet
	execResponse protocol.Response
}

func (h *recordingHandler) Handle(protocol.Packet) protocol.Response {
	h.ordinary++
	return protocol.Response{Status: protocol.StatusOK}
}

func (h *recordingHandler) ExecuteTransaction(queue []protocol.Packet) protocol.Response {
	h.transactions = append(h.transactions, append([]protocol.Packet(nil), queue...))
	return h.execResponse
}

func dispatch(t *testing.T, s *Server, tx *TxSession, op protocol.OpCode, req *pb.Request, want protocol.Status) *pb.Response {
	t.Helper()
	resp := s.handlePacket(&pb.Packet{RequestId: 1, Op: op.ToPbOperation(), Body: &pb.Packet_Request{Request: req}}, tx)
	if resp.GetStatus() != want.ToPbStatus() {
		t.Fatalf("%s: status = %v, want %s", op, resp.GetStatus(), want)
	}
	return resp
}

func TestDispatchTransactionLifecycle(t *testing.T) {
	h := &recordingHandler{execResponse: protocol.Response{Status: protocol.StatusOK}}
	s := Server{h: h}
	var tx, other TxSession
	empty := &pb.Request{}
	dispatch(t, &s, &tx, protocol.OpExec, empty, protocol.StatusInvalidArgument)
	dispatch(t, &s, &tx, protocol.OpDiscard, empty, protocol.StatusInvalidArgument)
	dispatch(t, &s, &tx, protocol.OpMulti, empty, protocol.StatusOK)
	dispatch(t, &s, &tx, protocol.OpExec, empty, protocol.StatusOK)
	if len(h.transactions) != 1 || len(h.transactions[0]) != 0 {
		t.Fatalf("empty EXEC: %+v", h.transactions)
	}
	assertResetTx(t, &tx)
	dispatch(t, &s, &tx, protocol.OpMulti, empty, protocol.StatusOK)
	dispatch(t, &s, &tx, protocol.OpSet, &pb.Request{Key: []byte("a"), Value: []byte("v")}, protocol.StatusQueued)
	dispatch(t, &s, &tx, protocol.OpGet, &pb.Request{Key: []byte("a")}, protocol.StatusQueued)
	dispatch(t, &s, &other, protocol.OpGet, &pb.Request{Key: []byte("a")}, protocol.StatusOK)
	if h.ordinary != 1 || len(h.transactions) != 1 {
		t.Fatal("queued commands ran before EXEC or affected another session")
	}
	h.execResponse = protocol.Response{Status: protocol.StatusInternalError, Message: "storage failure"}
	resp := dispatch(t, &s, &tx, protocol.OpExec, empty, protocol.StatusInternalError)
	if resp.GetMessage() != "storage failure" || len(h.transactions) != 2 || len(h.transactions[1]) != 2 || h.transactions[1][0].Op != protocol.OpSet || h.transactions[1][1].Op != protocol.OpGet {
		t.Fatalf("EXEC response %v, calls %+v", resp, h.transactions)
	}
	assertResetTx(t, &tx)
	dispatch(t, &s, &tx, protocol.OpMulti, empty, protocol.StatusOK)
	dispatch(t, &s, &tx, protocol.OpGet, &pb.Request{Key: []byte("k")}, protocol.StatusQueued)
	dispatch(t, &s, &tx, protocol.OpDiscard, empty, protocol.StatusOK)
	assertResetTx(t, &tx)
	if len(h.transactions) != 2 || h.ordinary != 1 {
		t.Fatal("DISCARD executed queued commands")
	}
}

func TestDispatchAbortsDirtyTransaction(t *testing.T) {
	for _, tc := range []struct {
		name string
		op   protocol.OpCode
		want protocol.Status
	}{
		{"invalid GET", protocol.OpGet, protocol.StatusInvalidArgument},
		{"nested MULTI", protocol.OpMulti, protocol.StatusInvalidArgument},
		{"not allowed", protocol.OpPing, protocol.StatusInvalidArgument},
		{"unknown command", protocol.OpUnspecified, protocol.StatusUnknownOpCode},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := &recordingHandler{}
			s := Server{h: h}
			var tx TxSession
			empty := &pb.Request{}
			key := &pb.Request{Key: []byte("k")}
			dispatch(t, &s, &tx, protocol.OpMulti, empty, protocol.StatusOK)
			dispatch(t, &s, &tx, protocol.OpGet, key, protocol.StatusQueued)
			for _, op := range []protocol.OpCode{protocol.OpExec, protocol.OpDiscard} {
				dispatch(t, &s, &tx, op, key, protocol.StatusInvalidArgument)
				if tx.Dirty {
					t.Fatalf("invalid %s dirtied transaction", op)
				}
			}
			dispatch(t, &s, &tx, tc.op, empty, tc.want)
			if !tx.Active || !tx.Dirty || len(tx.Queue) != 1 {
				t.Fatalf("invalid request changed the queue: %+v", tx)
			}
			dispatch(t, &s, &tx, protocol.OpGet, key, protocol.StatusQueued)
			dispatch(t, &s, &tx, protocol.OpExec, empty, protocol.StatusExecAbort)
			assertResetTx(t, &tx)
			if h.ordinary != 0 || len(h.transactions) != 0 {
				t.Fatal("aborted transaction reached Handler")
			}
		})
	}
}

func TestDispatchValidatesWholeBatchBeforeCallingHandler(t *testing.T) {
	h := &recordingHandler{}
	s := Server{h: h}
	var tx TxSession
	request := &pb.Request{BatchItems: []*pb.BatchItem{
		{Op: protocol.OpSet.ToPbOperation(), Key: []byte("k"), Value: []byte("v")},
		{Op: protocol.OpGet.ToPbOperation()},
	}}
	dispatch(t, &s, &tx, protocol.OpBatch, request, protocol.StatusInvalidArgument)
	if h.ordinary != 0 {
		t.Fatal("invalid BATCH reached Handler")
	}
	request.BatchItems[1].Key = []byte("k")
	dispatch(t, &s, &tx, protocol.OpBatch, request, protocol.StatusOK)
	if h.ordinary != 1 {
		t.Fatalf("valid BATCH reached Handler %d times", h.ordinary)
	}
}
