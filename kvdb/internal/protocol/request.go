package protocol

import "kvdb/internal/protocol/pb"

// Request contains the arguments for the operation in the packet.
type Request struct {
	Key        []byte
	Value      []byte
	TTLMs      uint64
	Pattern    string
	Cursor     uint64
	Limit      uint32
	BatchItems []BatchItem
}

// BatchItem contains the arguments for one operation in a batch.
type BatchItem struct {
	Op    OpCode
	Key   []byte
	Value []byte
	TTLMs uint64
}

// RequestFromPb converts a Protobuf request body to a Request.
func RequestFromPb(body *pb.Request) (Request, error) {
	if body == nil {
		return Request{}, ErrBadRequest
	}

	req := Request{
		Key:     body.GetKey(),
		Value:   body.GetValue(),
		TTLMs:   body.GetTtlMs(),
		Pattern: body.GetPattern(),
		Cursor:  body.GetCursor(),
		Limit:   body.GetLimit(),
	}
	if items := body.GetBatchItems(); len(items) != 0 {
		req.BatchItems = make([]BatchItem, len(items))
		for i, item := range items {
			if item == nil {
				return Request{}, ErrInvalidArgument
			}
			op, err := OpCodeFromPb(item.GetOp())
			if err != nil {
				return Request{}, ErrUnknownOpcode
			}
			req.BatchItems[i] = BatchItem{
				Op:    op,
				Key:   item.GetKey(),
				Value: item.GetValue(),
				TTLMs: item.GetTtlMs(),
			}
		}
	}

	return req, nil
}

// ToPbRequest converts a Request to a Protobuf request body.
func (req Request) ToPbRequest() *pb.Request {
	body := &pb.Request{
		Key:     req.Key,
		Value:   req.Value,
		TtlMs:   req.TTLMs,
		Pattern: req.Pattern,
		Cursor:  req.Cursor,
		Limit:   req.Limit,
	}
	if len(req.BatchItems) != 0 {
		body.BatchItems = make([]*pb.BatchItem, len(req.BatchItems))
		for i, item := range req.BatchItems {
			body.BatchItems[i] = &pb.BatchItem{
				Op:    item.Op.ToPbOperation(),
				Key:   item.Key,
				Value: item.Value,
				TtlMs: item.TTLMs,
			}
		}
	}

	return body
}
