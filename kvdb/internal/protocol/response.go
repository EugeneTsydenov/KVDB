package protocol

import "kvdb/internal/protocol/pb"

// Response contains the result of the operation in the packet.
type Response struct {
	Status       Status
	Value        []byte
	TTLMs        int64 // -1 means the key has no expiration.
	Deleted      uint64
	Keys         [][]byte
	Message      string
	BatchResults []BatchResult
}

// BatchResult contains the result of one operation in a batch.
type BatchResult struct {
	Op      OpCode
	Status  Status
	Value   []byte
	TTLMs   int64 // -1 means the key has no expiration.
	Deleted uint64
	Message string
}

// ResponseFromPb converts a Protobuf response body to a Response.
func ResponseFromPb(body *pb.Response) (Response, error) {
	if body == nil {
		return Response{}, ErrBadRequest
	}
	status, err := StatusFromPb(body.GetStatus())
	if err != nil {
		return Response{}, ErrInvalidArgument
	}

	resp := Response{
		Status:  status,
		Value:   body.GetValue(),
		TTLMs:   body.GetTtlMs(),
		Deleted: body.GetDeleted(),
		Keys:    body.GetKeys(),
		Message: body.GetMessage(),
	}
	if results := body.GetBatchResults(); len(results) != 0 {
		resp.BatchResults = make([]BatchResult, len(results))
		for i, result := range results {
			converted, err := batchResultFromPb(result)
			if err != nil {
				return Response{}, err
			}
			resp.BatchResults[i] = converted
		}
	}

	return resp, nil
}

// ToPbResponse converts a Response to a Protobuf response body.
func (resp Response) ToPbResponse() *pb.Response {
	body := &pb.Response{
		Status:  resp.Status.ToPbStatus(),
		Value:   resp.Value,
		TtlMs:   resp.TTLMs,
		Deleted: resp.Deleted,
		Keys:    resp.Keys,
		Message: resp.Message,
	}
	if len(resp.BatchResults) != 0 {
		body.BatchResults = make([]*pb.BatchResult, len(resp.BatchResults))
		for i, result := range resp.BatchResults {
			body.BatchResults[i] = &pb.BatchResult{
				Op:      result.Op.ToPbOperation(),
				Status:  result.Status.ToPbStatus(),
				Value:   result.Value,
				TtlMs:   result.TTLMs,
				Deleted: result.Deleted,
				Message: result.Message,
			}
		}
	}

	return body
}

func batchResultFromPb(result *pb.BatchResult) (BatchResult, error) {
	if result == nil {
		return BatchResult{}, ErrInvalidArgument
	}
	op, err := OpCodeFromPb(result.GetOp())
	if err != nil {
		return BatchResult{}, ErrInvalidArgument
	}
	status, err := StatusFromPb(result.GetStatus())
	if err != nil {
		return BatchResult{}, ErrInvalidArgument
	}

	return BatchResult{
		Op:      op,
		Status:  status,
		Value:   result.GetValue(),
		TTLMs:   result.GetTtlMs(),
		Deleted: result.GetDeleted(),
		Message: result.GetMessage(),
	}, nil
}
