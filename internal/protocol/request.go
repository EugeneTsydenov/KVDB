package protocol

import (
	"bytes"

	"kvdb/internal/protocol/pb"
)

type Request struct {
	Header Header

	Key     []byte
	Value   []byte
	TTLMs   uint64
	Pattern string
	Cursor  uint64
	Limit   uint32

	BatchItems []BatchItem
}

// BatchItem contains the arguments for one operation in a batch.
type BatchItem struct {
	Op    OpCode
	Key   []byte
	Value []byte
	TTLMs uint64
}

func EncodeRequest(req Request) ([]byte, error) {
	if !req.Header.Op.Valid() {
		return nil, ErrUnknownOpcode
	}

	batchItems := make([]*pb.BatchItem, 0, len(req.BatchItems))
	for _, item := range req.BatchItems {
		batchItems = append(batchItems, &pb.BatchItem{
			Op:    item.Op.ToPbOperation(),
			Key:   item.Key,
			Value: item.Value,
			TtlMs: item.TTLMs,
		})
	}

	packet := &pb.Packet{
		Version:   ProtocolVersion,
		ClientId:  req.Header.ClientID,
		RequestId: req.Header.RequestID,
		Sequence:  req.Header.Sequence,
		Op:        req.Header.Op.ToPbOperation(),

		Body: &pb.Packet_Request{
			Request: &pb.Request{
				Key:        req.Key,
				Value:      req.Value,
				TtlMs:      req.TTLMs,
				Pattern:    req.Pattern,
				Cursor:     req.Cursor,
				Limit:      req.Limit,
				BatchItems: batchItems,
			},
		},
	}

	return Encode(packet)
}

func DecodeRequest(data []byte) (Request, error) {
	packet, err := Decode(data)
	if err != nil {
		return Request{}, err
	}

	body, ok := packet.GetBody().(*pb.Packet_Request)
	if !ok {
		return Request{}, ErrInvalidPacket
	}

	op, err := OpCodeFromPb(packet.GetOp())
	if err != nil {
		return Request{}, err
	}

	req := body.Request

	items := req.GetBatchItems()
	var batchItems []BatchItem
	if len(items) != 0 {
		batchItems = make([]BatchItem, len(items))
	}
	for i, item := range items {
		itemOp, err := OpCodeFromPb(item.GetOp())
		if err != nil {
			return Request{}, err
		}

		batchItems[i] = BatchItem{
			Op:    itemOp,
			Key:   bytes.Clone(item.GetKey()),
			Value: bytes.Clone(item.GetValue()),
			TTLMs: item.GetTtlMs(),
		}
	}

	return Request{
		Header: Header{
			Op:        op,
			ClientID:  packet.GetClientId(),
			RequestID: packet.GetRequestId(),
			Sequence:  packet.GetSequence(),
		},

		Key:        bytes.Clone(req.GetKey()),
		Value:      bytes.Clone(req.GetValue()),
		TTLMs:      req.GetTtlMs(),
		Pattern:    req.GetPattern(),
		Cursor:     req.GetCursor(),
		Limit:      req.GetLimit(),
		BatchItems: batchItems,
	}, nil
}
