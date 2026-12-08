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

		op := result.GetOp()
		if !validOperation(op) || op == pb.Operation_OPERATION_BATCH || op == pb.Operation_OPERATION_KEYS {
			return ErrInvalidPacket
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
