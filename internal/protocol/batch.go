package protocol

import "kvdb/internal/protocol/pb"

const (
	maxBatchItems    = 16
	maxBatchErrorLen = 32
)

func validateBatchRequest(req *pb.Request) error {
	if !emptyRequest(req) {
		return ErrInvalidPacket
	}

	items := req.GetBatchItems()
	if len(items) == 0 || len(items) > maxBatchItems {
		return ErrInvalidArgument
	}

	for _, item := range items {
		if item == nil {
			return ErrInvalidPacket
		}

		op := item.GetOp()
		if op == pb.Operation_OPERATION_BATCH || op == pb.Operation_OPERATION_KEYS {
			return ErrInvalidArgument
		}

		if err := validateRequest(op, &pb.Request{
			Key: item.GetKey(), Value: item.GetValue(), TtlMs: item.GetTtlMs(),
		}); err != nil {
			return err
		}
	}

	return nil
}

//nolint:cyclop
func validateBatchResponse(res *pb.Response) error {
	results := res.GetBatchResults()
	if !emptyResponseData(res) || len(results) == 0 || len(results) > maxBatchItems {
		return ErrInvalidPacket
	}

	for _, result := range results {
		if result == nil {
			return ErrInvalidPacket
		}
		if len(result.GetMessage()) > maxBatchErrorLen {
			return ErrPacketTooLarge
		}

		// Only the originating request can identify the exact operation at this index.
		// Validate that the fields and status can represent a supported result.
		op := pb.Operation_OPERATION_PING
		switch {
		case result.GetStatus() == pb.Status_STATUS_NOT_FOUND, len(result.GetValue()) != 0:
			op = pb.Operation_OPERATION_GET
		case result.GetStatus() == pb.Status_STATUS_NOT_SET:
			op = pb.Operation_OPERATION_SETNX
		case result.GetTtlMs() != 0:
			op = pb.Operation_OPERATION_TTL
		case result.GetDeleted() != 0:
			op = pb.Operation_OPERATION_DEL
		}

		if err := validateResponse(op, &pb.Response{
			Status:  result.GetStatus(),
			Value:   result.GetValue(),
			TtlMs:   result.GetTtlMs(),
			Deleted: result.GetDeleted(),
			Message: result.GetMessage(),
		}); err != nil {
			return err
		}
	}

	return nil
}
