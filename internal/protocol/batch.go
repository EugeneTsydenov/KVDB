package protocol

import (
	"strings"

	"kvdb/internal/protocol/pb"

	"google.golang.org/protobuf/proto"
)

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

// validateBatchResponseSize bounds the reply before any batch operation runs.
func validateBatchResponseSize(request *pb.Packet) error {
	items := request.GetRequest().GetBatchItems()
	results := make([]*pb.BatchResult, len(items))
	longestMessage := strings.Repeat("x", maxBatchErrorLen)
	var largestValue []byte

	for i, item := range items {
		op := item.GetOp()
		failure := &pb.BatchResult{Op: op, Status: pb.Status_STATUS_INTERNAL_ERROR, Message: longestMessage}
		success := &pb.BatchResult{Op: op, Status: pb.Status_STATUS_OK}

		switch op {
		case pb.Operation_OPERATION_GET:
			if largestValue == nil {
				largestValue = make([]byte, MaxValueLen)
			}
			success.Value = largestValue
		case pb.Operation_OPERATION_TTL:
			success.TtlMs = int64(MaxTTLMs)
		case pb.Operation_OPERATION_DEL:
			success.Deleted = 1
		}

		results[i] = failure
		if proto.Size(success) > proto.Size(failure) {
			results[i] = success
		}
	}

	reply := &pb.Packet{
		Version:   ProtocolVersion,
		ClientId:  request.GetClientId(),
		RequestId: request.GetRequestId(),
		Sequence:  request.GetSequence(),
		Op:        request.GetOp(),
		Body: &pb.Packet_Response{
			Response: &pb.Response{Status: pb.Status_STATUS_OK, BatchResults: results},
		},
	}
	if proto.Size(reply) > MaxPacketSize {
		return ErrPacketTooLarge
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
