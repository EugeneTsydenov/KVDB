package server

import "kvdb/internal/protocol"

const maxTxQueueSize = 1024

type TxSession struct {
	Active bool
	Dirty  bool
	Queue  []protocol.Packet
}

func (tx *TxSession) Multi() error {
	if tx.Active {
		tx.Dirty = true

		return protocol.ErrInvalidArgument
	}

	tx.Reset()
	tx.Active = true

	return nil
}

func (tx *TxSession) Enqueue(packet protocol.Packet) error {
	if !tx.Active {
		return protocol.ErrInvalidArgument
	}

	switch packet.Op {
	case protocol.OpGet, protocol.OpSet, protocol.OpSetNX, protocol.OpDel, protocol.OpTTL, protocol.OpExpire:
	default:
		tx.Dirty = true
		if err := packet.Op.Validate(); err != nil {
			return protocol.ErrUnknownOpcode
		}

		return protocol.ErrInvalidArgument
	}

	if packet.Request == nil || packet.Response != nil {
		tx.Dirty = true

		return protocol.ErrBadRequest
	}

	if err := protocol.ValidateRequest(packet.Op, packet.Request.ToPbRequest()); err != nil {
		tx.Dirty = true

		return err
	}

	if len(tx.Queue) >= maxTxQueueSize {
		tx.Dirty = true

		return protocol.ErrTooLarge
	}

	tx.Queue = append(tx.Queue, packet)

	return nil
}

func (tx *TxSession) Discard() error {
	if !tx.Active {
		return protocol.ErrInvalidArgument
	}

	tx.Reset()

	return nil
}

func (tx *TxSession) Reset() {
	tx.Active = false
	tx.Dirty = false
	tx.Queue = nil
}
