//nolint:dupl
package protocol

import (
	"errors"
	"fmt"

	"kvdb/internal/protocol/pb"
)

// OpCode identifies a KVDB operation in Go.
type OpCode int32

const (
	OpUnspecified OpCode = iota
	OpPing
	OpGet
	OpSet
	OpSetNX
	OpDel
	OpTTL
	OpExpire
	OpKeys
	OpBatch
	OpMulti
	OpExec
	OpDiscard
)

var ErrUnknownOpCode = errors.New("unknown opcode")

// Validate returns ErrUnknownOpCode if the code does not identify a command.
func (op OpCode) Validate() error {
	switch op {
	case OpPing, OpGet, OpSet, OpSetNX, OpDel, OpTTL, OpExpire, OpKeys, OpBatch, OpMulti, OpExec, OpDiscard:
		return nil
	default:
		return ErrUnknownOpCode
	}
}

// ToPbOperation returns the corresponding Protobuf operation or UNSPECIFIED for an invalid code.
//
//nolint:cyclop // Each case maps one operation.
func (op OpCode) ToPbOperation() pb.Operation {
	switch op {
	case OpPing:
		return pb.Operation_OPERATION_PING
	case OpGet:
		return pb.Operation_OPERATION_GET
	case OpSet:
		return pb.Operation_OPERATION_SET
	case OpSetNX:
		return pb.Operation_OPERATION_SETNX
	case OpDel:
		return pb.Operation_OPERATION_DEL
	case OpTTL:
		return pb.Operation_OPERATION_TTL
	case OpExpire:
		return pb.Operation_OPERATION_EXPIRE
	case OpKeys:
		return pb.Operation_OPERATION_KEYS
	case OpBatch:
		return pb.Operation_OPERATION_BATCH
	case OpMulti:
		return pb.Operation_OPERATION_MULTI
	case OpExec:
		return pb.Operation_OPERATION_EXEC
	case OpDiscard:
		return pb.Operation_OPERATION_DISCARD
	default:
		return pb.Operation_OPERATION_UNSPECIFIED
	}
}

// OpCodeFromPb converts a Protobuf command to its Go operation code.
//
//nolint:cyclop // Each case maps one operation.
func OpCodeFromPb(operation pb.Operation) (OpCode, error) {
	switch operation {
	case pb.Operation_OPERATION_PING:
		return OpPing, nil
	case pb.Operation_OPERATION_GET:
		return OpGet, nil
	case pb.Operation_OPERATION_SET:
		return OpSet, nil
	case pb.Operation_OPERATION_SETNX:
		return OpSetNX, nil
	case pb.Operation_OPERATION_DEL:
		return OpDel, nil
	case pb.Operation_OPERATION_TTL:
		return OpTTL, nil
	case pb.Operation_OPERATION_EXPIRE:
		return OpExpire, nil
	case pb.Operation_OPERATION_KEYS:
		return OpKeys, nil
	case pb.Operation_OPERATION_BATCH:
		return OpBatch, nil
	case pb.Operation_OPERATION_MULTI:
		return OpMulti, nil
	case pb.Operation_OPERATION_EXEC:
		return OpExec, nil
	case pb.Operation_OPERATION_DISCARD:
		return OpDiscard, nil
	default:
		return OpUnspecified, ErrUnknownOpCode
	}
}

//nolint:cyclop // Each case names one operation.
func (op OpCode) String() string {
	switch op {
	case OpUnspecified:
		return "UNSPECIFIED"
	case OpPing:
		return "PING"
	case OpGet:
		return "GET"
	case OpSet:
		return "SET"
	case OpSetNX:
		return "SETNX"
	case OpDel:
		return "DEL"
	case OpTTL:
		return "TTL"
	case OpExpire:
		return "EXPIRE"
	case OpKeys:
		return "KEYS"
	case OpBatch:
		return "BATCH"
	case OpMulti:
		return "MULTI"
	case OpExec:
		return "EXEC"
	case OpDiscard:
		return "DISCARD"
	default:
		return fmt.Sprintf("OpCode(%d)", int(op))
	}
}
