package protocol

import (
	"kvdb/internal/protocol/pb"

	"google.golang.org/protobuf/proto"
)

const maxTxItems = 16

func validateTxRequest(packet *pb.Packet) error {
	req := packet.GetRequest()
	if req == nil || !emptyRequest(req) {
		return ErrInvalidPacket
	}

	items := req.GetBatchItems()
	if len(items) == 0 || len(items) > maxTxItems {
		return ErrInvalidArgument
	}

	for _, item := range items {
		if err := validateTxItem(item); err != nil {
			return err
		}
	}

	return validateTxResponseSize(packet)
}

func validateTxItem(item *pb.BatchItem) error {
	if item == nil {
		return ErrInvalidPacket
	}
	op := item.GetOp()
	if !validTxOperation(op) {
		if op == pb.Operation_OPERATION_TX || validOperation(op) {
			return ErrInvalidArgument
		}

		return ErrUnknownOpcode
	}

	return validateRequest(op, &pb.Request{
		Key:   item.GetKey(),
		Value: item.GetValue(),
		TtlMs: item.GetTtlMs(),
	})
}

func validateTxResponseSize(request *pb.Packet) error {
	items := request.GetRequest().GetBatchItems()
	results := make([]*pb.BatchResult, len(items))
	var largestValue []byte
	for i, item := range items {
		result := &pb.BatchResult{Op: item.GetOp(), Status: pb.Status_STATUS_OK}
		// NOT_FOUND and NOT_SET have the same encoded status size and no data.
		switch item.GetOp() {
		case pb.Operation_OPERATION_GET:
			if largestValue == nil {
				largestValue = make([]byte, MaxValueLen)
			}
			result.Value = largestValue
		case pb.Operation_OPERATION_DEL:
			result.Deleted = 1
		case pb.Operation_OPERATION_TTL:
			result.TtlMs = int64(MaxTTLMs)
		}
		results[i] = result
	}

	reply := &pb.Packet{
		Version:   request.GetVersion(),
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

func validateTxResponse(res *pb.Response) error {
	results := res.GetBatchResults()
	if !emptyResponseData(res) || len(results) == 0 || len(results) > maxTxItems {
		return ErrInvalidPacket
	}

	for _, result := range results {
		if result == nil || !validTxOperation(result.GetOp()) || isErrorStatus(result.GetStatus()) {
			return ErrInvalidPacket
		}
		if err := validateResponse(result.GetOp(), &pb.Response{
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

func validTxOperation(op pb.Operation) bool {
	switch op {
	case pb.Operation_OPERATION_GET,
		pb.Operation_OPERATION_SET,
		pb.Operation_OPERATION_SETNX,
		pb.Operation_OPERATION_DEL,
		pb.Operation_OPERATION_TTL,
		pb.Operation_OPERATION_EXPIRE:
		return true
	default:
		return false
	}
}
