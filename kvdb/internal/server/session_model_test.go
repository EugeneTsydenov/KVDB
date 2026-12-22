package server

import (
	"errors"
	"fmt"
	"math/rand"
	"net"
	"sync"
	"testing"
	"time"

	"kvdb/internal/handler"
	p "kvdb/internal/protocol"
	"kvdb/internal/protocol/pb"
	"kvdb/internal/storage"
)

func TestTransactionSessionModel(t *testing.T) {
	for _, seed := range []int64{139, 9921, 6418} {
		rng := rand.New(rand.NewSource(seed))
		store := storage.NewMemoryStore(64)
		h, err := handler.New(store)
		if err != nil {
			t.Fatal(err)
		}
		s := Server{h: h}
		var tx TxSession
		type command struct {
			op         p.OpCode
			key, value string
		}
		var queue []command
		active, dirty := false, false
		state := map[string]string{}
		keys := []string{"a", "b", "c"}
		types := []p.OpCode{p.OpMulti, p.OpExec, p.OpDiscard, p.OpSet, p.OpGet, p.OpDel, p.OpGet}
		apply := func(c command) p.BatchResult {
			entry := p.BatchResult{Op: c.op, Status: p.StatusOK}
			val, exists := state[c.key]
			switch c.op {
			case p.OpSet:
				state[c.key] = c.value
			case p.OpGet:
				if exists {
					entry.Value = []byte(val)
				} else {
					entry.Status = p.StatusNotFound
				}
			case p.OpDel:
				if exists {
					entry.Deleted = 1
				}
				delete(state, c.key)
			}
			return entry
		}
		for step := range 800 {
			pick := rng.Intn(len(types))
			cmd := command{op: types[pick]}
			var req pb.Request
			if pick >= 3 && pick <= 5 {
				cmd.key = keys[rng.Intn(len(keys))]
				req.Key = []byte(cmd.key)
				if cmd.op == p.OpSet {
					cmd.value = fmt.Sprintf("%d", step)
					req.Value = []byte(cmd.value)
				}
			}
			expected := p.BatchResult{Op: cmd.op, Status: p.StatusOK}
			var executed []p.BatchResult
			switch {
			case cmd.op == p.OpMulti:
				if active {
					dirty = true
					expected.Status = p.StatusInvalidArgument
				} else {
					active = true
				}
			case cmd.op == p.OpDiscard || cmd.op == p.OpExec:
				if !active {
					expected.Status = p.StatusInvalidArgument
					break
				}
				if cmd.op == p.OpExec {
					if dirty {
						expected.Status = p.StatusExecAbort
					} else {
						for _, item := range queue {
							executed = append(executed, apply(item))
						}
					}
				}
				active, dirty, queue = false, false, nil
			case cmd.key == "":
				dirty = active
				expected.Status = p.StatusInvalidArgument
			case active:
				queue = append(queue, cmd)
				expected.Status = p.StatusQueued
			default:
				expected = apply(cmd)
			}
			wire := &pb.Packet{RequestId: uint64(step + 1), Op: cmd.op.ToPbOperation(), Body: &pb.Packet_Request{Request: &req}}
			got, err := p.ResponseFromPb(s.handlePacket(wire, &tx))
			if err != nil || got.Status != expected.Status || got.Deleted != expected.Deleted || string(got.Value) != string(expected.Value) || len(got.BatchResults) != len(executed) {
				t.Fatalf("seed=%d step=%d %v: got %+v (%v), want %+v results %v", seed, step, cmd, got, err, expected, executed)
			}
			for i, want := range executed {
				item := got.BatchResults[i]
				if item.Op != want.Op || item.Status != want.Status || item.Deleted != want.Deleted || string(item.Value) != string(want.Value) {
					t.Fatalf("seed=%d step=%d result=%d: got %+v want %+v", seed, step, i, item, want)
				}
			}
			if tx.Active != active || tx.Dirty != dirty || len(tx.Queue) != len(queue) {
				t.Fatalf("seed=%d step=%d session disagrees with model", seed, step)
			}
			for _, key := range keys {
				value, err := store.Get(key)
				want, ok := state[key]
				if ok && (err != nil || string(value.Data) != want) || !ok && !errors.Is(err, storage.ErrEntryNotFound) {
					t.Fatalf("seed=%d step=%d committed %q: %q %v, want %q (exists=%t)", seed, step, key, value.Data, err, want, ok)
				}
			}
		}
	}
}

func TestTCPAcceptCloseRace(t *testing.T) {
	for round := range 8 {
		t.Run(fmt.Sprint(round), func(t *testing.T) {
			h, err := handler.New(storage.NewMemoryStore(64))
			if err != nil {
				t.Fatal(err)
			}
			s, addr, cancel, served := startTCP(t, h, Config{MaxConnections: 8, IdleTimeout: time.Second})
			const peers = 12
			ready, start := make(chan struct{}, peers+3), make(chan struct{})
			var work sync.WaitGroup
			for i := range peers + 3 {
				work.Go(func() {
					ready <- struct{}{}
					<-start
					switch i {
					case peers:
						cancel()
					case peers + 1, peers + 2:
						if err := s.Close(); err != nil {
							t.Errorf("Close: %v", err)
						}
					default:
						c, err := net.DialTimeout("tcp", addr, 250*time.Millisecond)
						if err == nil {
							_ = c.Close()
						}
					}
				})
			}
			for range peers + 3 {
				<-ready
			}
			close(start)
			done := make(chan struct{})
			go func() { work.Wait(); close(done) }()
			waitSignal(t, done, "Accept and Close race did not finish")
			waitShutdownResult(t, served, nil)
			waitConnections(t, s, 0)
		})
	}
}
