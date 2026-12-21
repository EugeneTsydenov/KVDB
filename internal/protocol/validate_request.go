package protocol

import (
	"math"
	"regexp"
	"time"

	"kvdb/internal/protocol/pb"
)

const (
	maxKeySize     = 256
	maxValueSize   = 1024
	maxPatternSize = 256
	maxBatchItems  = 1024
	maxTTLMs       = uint64(math.MaxInt64 / int64(time.Millisecond))
)

// ValidateRequest checks the arguments for the given operation.
//
//nolint:cyclop // Each case dispatches one operation.
func ValidateRequest(op OpCode, req *pb.Request) error {
	if req == nil {
		return ErrBadRequest
	}

	switch op {
	case OpPing:
		return validatePing(req)
	case OpGet:
		return validateGet(req)
	case OpSet:
		return validateSet(req)
	case OpSetNX:
		return validateSetNX(req)
	case OpDel:
		return validateDel(req)
	case OpTTL:
		return validateTTL(req)
	case OpExpire:
		return validateExpire(req)
	case OpKeys:
		return validateKeys(req)
	case OpBatch:
		return validateBatch(req)
	case OpMulti:
		return validateMulti(req)
	case OpExec:
		return validateExec(req)
	case OpDiscard:
		return validateDiscard(req)
	default:
		return ErrUnknownOpcode
	}
}

func validatePing(req *pb.Request) error {
	return validateNoArguments(req)
}

func validateGet(req *pb.Request) error {
	return validateKeyOnly(req)
}

func validateDel(req *pb.Request) error {
	return validateKeyOnly(req)
}

func validateTTL(req *pb.Request) error {
	return validateKeyOnly(req)
}

func validateKeyOnly(req *pb.Request) error {
	if err := validateKey(req.GetKey()); err != nil {
		return err
	}
	if len(req.GetValue()) != 0 || req.GetTtlMs() != 0 ||
		req.GetPattern() != "" || req.GetCursor() != 0 ||
		req.GetLimit() != 0 || len(req.GetBatchItems()) != 0 {
		return ErrInvalidArgument
	}

	return nil
}

func validateSet(req *pb.Request) error {
	if err := validateKey(req.GetKey()); err != nil {
		return err
	}
	if len(req.GetValue()) > maxValueSize {
		return ErrTooLarge
	}
	if req.GetTtlMs() > maxTTLMs || req.GetPattern() != "" || req.GetCursor() != 0 ||
		req.GetLimit() != 0 || len(req.GetBatchItems()) != 0 {
		return ErrInvalidArgument
	}

	return nil
}

func validateSetNX(req *pb.Request) error {
	return validateSet(req)
}

func validateExpire(req *pb.Request) error {
	if err := validateKey(req.GetKey()); err != nil {
		return err
	}

	ttlMs := req.GetTtlMs()
	if ttlMs == 0 || ttlMs > maxTTLMs {
		return ErrInvalidArgument
	}
	if len(req.GetValue()) != 0 || req.GetPattern() != "" || req.GetCursor() != 0 ||
		req.GetLimit() != 0 || len(req.GetBatchItems()) != 0 {
		return ErrInvalidArgument
	}

	return nil
}

func validateKeys(req *pb.Request) error {
	pattern := req.GetPattern()
	if len(pattern) > maxPatternSize {
		return ErrTooLarge
	}
	if len(req.GetKey()) != 0 || len(req.GetValue()) != 0 || req.GetTtlMs() != 0 ||
		req.GetCursor() != 0 || req.GetLimit() != 0 || len(req.GetBatchItems()) != 0 {
		return ErrInvalidArgument
	}
	if _, err := regexp.Compile(pattern); err != nil {
		return ErrInvalidArgument
	}

	return nil
}

//nolint:cyclop
func validateBatch(req *pb.Request) error {
	items := req.GetBatchItems()
	if len(items) == 0 {
		return ErrInvalidArgument
	}
	if len(items) > maxBatchItems {
		return ErrTooLarge
	}
	if len(req.GetKey()) != 0 || len(req.GetValue()) != 0 || req.GetTtlMs() != 0 ||
		req.GetPattern() != "" || req.GetCursor() != 0 || req.GetLimit() != 0 {
		return ErrInvalidArgument
	}

	for _, item := range items {
		if err := validateBatchItem(item); err != nil {
			return err
		}
	}

	return nil
}

func validateBatchItem(item *pb.BatchItem) error {
	if item == nil {
		return ErrInvalidArgument
	}

	req := pb.Request{
		Key:   item.GetKey(),
		Value: item.GetValue(),
		TtlMs: item.GetTtlMs(),
	}
	switch item.GetOp() {
	case pb.Operation_OPERATION_GET, pb.Operation_OPERATION_DEL, pb.Operation_OPERATION_TTL:
		return validateKeyOnly(&req)
	case pb.Operation_OPERATION_SET, pb.Operation_OPERATION_SETNX:
		return validateSet(&req)
	case pb.Operation_OPERATION_EXPIRE:
		return validateExpire(&req)
	default:
		return ErrUnknownOpcode
	}
}

func validateMulti(req *pb.Request) error {
	return validateNoArguments(req)
}

func validateExec(req *pb.Request) error {
	return validateNoArguments(req)
}

func validateDiscard(req *pb.Request) error {
	return validateNoArguments(req)
}

func validateNoArguments(req *pb.Request) error {
	if len(req.GetKey()) != 0 || len(req.GetValue()) != 0 || req.GetTtlMs() != 0 ||
		req.GetPattern() != "" || req.GetCursor() != 0 || req.GetLimit() != 0 || len(req.GetBatchItems()) != 0 {
		return ErrInvalidArgument
	}

	return nil
}

func validateKey(key []byte) error {
	if len(key) == 0 {
		return ErrInvalidArgument
	}
	if len(key) > maxKeySize {
		return ErrTooLarge
	}

	return nil
}
