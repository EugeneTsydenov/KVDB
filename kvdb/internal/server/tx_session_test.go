package server

import (
	"errors"
	"testing"

	"kvdb/internal/protocol"
)

func TestTxSessionLimitsAndReset(t *testing.T) {
	var tx TxSession
	packet := protocol.Packet{Op: protocol.OpGet, Request: &protocol.Request{Key: []byte("key")}}
	if err := tx.Enqueue(packet); !errors.Is(err, protocol.ErrInvalidArgument) {
		t.Fatalf("inactive enqueue = %v", err)
	}
	if err := tx.Discard(); !errors.Is(err, protocol.ErrInvalidArgument) {
		t.Fatalf("inactive discard = %v", err)
	}
	if err := tx.Multi(); err != nil {
		t.Fatal(err)
	}
	for i := range 1024 {
		packet.RequestID = uint64(i + 1)
		if err := tx.Enqueue(packet); err != nil {
			t.Fatalf("enqueue %d: %v", i, err)
		}
	}
	if err := tx.Enqueue(packet); !errors.Is(err, protocol.ErrTooLarge) {
		t.Fatalf("enqueue past limit = %v", err)
	}
	if !tx.Active || !tx.Dirty || len(tx.Queue) != 1024 || tx.Queue[0].RequestID != 1 || tx.Queue[1023].RequestID != 1024 {
		t.Fatal("queue overflow changed the stored commands or failed to mark the session dirty")
	}
	if err := tx.Discard(); err != nil {
		t.Fatal(err)
	}
	assertResetTx(t, &tx)
}

func TestTxSessionFailedEnqueueKeepsExistingQueue(t *testing.T) {
	for _, tc := range []struct {
		name   string
		packet protocol.Packet
		want   error
	}{
		{"forbidden command", protocol.Packet{Op: protocol.OpPing, Request: &protocol.Request{}}, protocol.ErrInvalidArgument},
		{"unknown command", protocol.Packet{Op: protocol.OpUnspecified, Request: &protocol.Request{}}, protocol.ErrUnknownOpcode},
		{"missing request", protocol.Packet{Op: protocol.OpGet}, protocol.ErrBadRequest},
		{"two bodies", protocol.Packet{Op: protocol.OpGet, Request: &protocol.Request{}, Response: &protocol.Response{}}, protocol.ErrBadRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var tx TxSession
			valid := protocol.Packet{Op: protocol.OpGet, Request: &protocol.Request{Key: []byte("key")}}
			if err := tx.Multi(); err != nil {
				t.Fatal(err)
			}
			if err := tx.Enqueue(valid); err != nil {
				t.Fatal(err)
			}
			if err := tx.Enqueue(tc.packet); !errors.Is(err, tc.want) {
				t.Fatalf("invalid enqueue = %v, want %v", err, tc.want)
			}
			if !tx.Active || !tx.Dirty || len(tx.Queue) != 1 || tx.Queue[0].Request != valid.Request {
				t.Fatal("failed enqueue changed existing queue")
			}
			if err := tx.Enqueue(valid); err != nil || len(tx.Queue) != 2 || !tx.Dirty {
				t.Fatalf("valid enqueue into dirty session: err=%v, count=%d, dirty=%t", err, len(tx.Queue), tx.Dirty)
			}
		})
	}
}

func assertResetTx(t *testing.T, tx *TxSession) {
	t.Helper()
	if tx.Active || tx.Dirty || tx.Queue != nil {
		t.Fatalf("session should be reset: %+v", tx)
	}
}
