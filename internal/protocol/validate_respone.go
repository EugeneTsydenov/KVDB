package protocol

import "kvdb/internal/protocol/pb"

// ValidateResponse checks the format of a server response for the given operation.
//
//nolint:cyclop
func ValidateResponse(op OpCode, resp *pb.Response) error {
	if resp == nil {
		return ErrBadRequest
	}
	if err := op.Validate(); err != nil {
		return ErrUnknownOpcode
	}

	status, err := StatusFromPb(resp.GetStatus())
	if err != nil {
		return ErrInvalidArgument
	}

	results := resp.GetBatchResults()
	if len(results) == 0 {
		if op == OpBatch && status == StatusOK {
			return ErrInvalidArgument
		}

		return validateResponseResult(op, status, resp.GetDeleted(), resp.GetTtlMs())
	}
	if status != StatusOK || (op != OpBatch && op != OpExec) {
		return ErrInvalidArgument
	}
	for _, result := range results {
		if err := validateBatchResult(result); err != nil {
			return err
		}
	}

	return nil
}

func validateBatchResult(result *pb.BatchResult) error {
	if result == nil {
		return ErrInvalidArgument
	}

	status, err := StatusFromPb(result.GetStatus())
	if err != nil {
		return ErrInvalidArgument
	}
	op, err := OpCodeFromPb(result.GetOp())
	if err != nil {
		return ErrInvalidArgument
	}

	// BATCH and EXEC currently support the same result operations.
	switch op {
	case OpGet, OpSet, OpSetNX, OpDel, OpTTL, OpExpire:
		return validateResponseResult(op, status, result.GetDeleted(), result.GetTtlMs())
	default:
		return ErrInvalidArgument
	}
}

func validateResponseResult(op OpCode, status Status, deleted uint64, ttlMs int64) error {
	if status != StatusOK {
		return nil
	}

	switch op {
	case OpDel:
		if deleted > 1 {
			return ErrInvalidArgument
		}
	case OpTTL:
		if ttlMs < -1 {
			return ErrInvalidArgument
		}
	}

	return nil
}
