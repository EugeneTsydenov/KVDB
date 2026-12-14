package protocol

import (
	"bytes"
	"errors"
	"slices"

	"kvdb/internal/protocol/pb"
)

type Response struct {
	Header Header

	Status  Status
	Value   []byte
	TTLMs   int64
	Deleted uint64
	Keys    []string
	Message string

	BatchResults []BatchResult
}

// BatchResult contains the result for the operation at the corresponding index.
type BatchResult struct {
	Op      OpCode
	Status  Status
	Value   []byte
	TTLMs   int64
	Deleted uint64
	Message string
}

func EncodeResponse(resp Response) ([]byte, error) {
	if !resp.Status.Valid() {
		return nil, ErrInvalidPacket
	}

	data, err := encodeResponse(resp)
	if err == nil {
		return data, nil
	}

	if resp.Header.Op == OpBatch || resp.Header.Op == OpTx || !errors.Is(err, ErrPacketTooLarge) {
		return nil, err
	}

	// Replace an oversized response with a small error.
	resp = Response{
		Header:  resp.Header,
		Status:  StatusTooLarge,
		Message: "response exceeds size limit",
	}

	return encodeResponse(resp)
}

func encodeResponse(resp Response) ([]byte, error) {
	// Sort a copy so callers retain ownership of their result slice.
	sortedKeys := slices.Clone(resp.Keys)
	slices.Sort(sortedKeys)
	keys := make([][]byte, len(resp.Keys))

	for i, key := range sortedKeys {
		keys[i] = []byte(key)
	}

	batchResults := make([]*pb.BatchResult, 0, len(resp.BatchResults))
	for _, result := range resp.BatchResults {
		batchResults = append(batchResults, &pb.BatchResult{
			Op:      result.Op.ToPbOperation(),
			Status:  result.Status.ToPbStatus(),
			Value:   result.Value,
			TtlMs:   result.TTLMs,
			Deleted: result.Deleted,
			Message: result.Message,
		})
	}

	packet := &pb.Packet{
		Version:   ProtocolVersion,
		ClientId:  resp.Header.ClientID,
		RequestId: resp.Header.RequestID,
		Sequence:  resp.Header.Sequence,
		Op:        resp.Header.Op.ToPbOperation(),

		Body: &pb.Packet_Response{
			Response: &pb.Response{
				Status:       resp.Status.ToPbStatus(),
				Value:        resp.Value,
				TtlMs:        resp.TTLMs,
				Deleted:      resp.Deleted,
				Keys:         keys,
				Message:      resp.Message,
				BatchResults: batchResults,
			},
		},
	}

	return Encode(packet)
}

//nolint:funlen
func DecodeResponse(data []byte) (Response, error) {
	packet, err := Decode(data)
	if err != nil {
		return Response{}, err
	}

	body, ok := packet.GetBody().(*pb.Packet_Response)
	if !ok {
		return Response{}, ErrInvalidPacket
	}

	// Error responses preserve unknown operation numbers from the request.
	op := OpCode(packet.GetOp())

	status, err := StatusFromPb(body.Response.GetStatus())
	if err != nil {
		return Response{}, err
	}

	pbResp := body.Response

	keys := make([]string, len(pbResp.GetKeys()))

	for i, key := range pbResp.GetKeys() {
		keys[i] = string(key)
	}

	results := pbResp.GetBatchResults()
	//nolint:prealloc
	var batchResults []BatchResult
	if len(results) != 0 {
		batchResults = make([]BatchResult, 0, len(results))
	}
	for _, result := range results {
		resultOp, err := OpCodeFromPb(result.GetOp())
		if err != nil {
			return Response{}, err
		}
		resultStatus, err := StatusFromPb(result.GetStatus())
		if err != nil {
			return Response{}, err
		}

		batchResults = append(batchResults, BatchResult{
			Op:      resultOp,
			Status:  resultStatus,
			Value:   bytes.Clone(result.GetValue()),
			TTLMs:   result.GetTtlMs(),
			Deleted: result.GetDeleted(),
			Message: result.GetMessage(),
		})
	}

	return Response{
		Header: Header{
			Op:        op,
			ClientID:  packet.GetClientId(),
			RequestID: packet.GetRequestId(),
			Sequence:  packet.GetSequence(),
		},

		Status:       status,
		Value:        bytes.Clone(pbResp.GetValue()),
		TTLMs:        pbResp.GetTtlMs(),
		Deleted:      pbResp.GetDeleted(),
		Keys:         keys,
		Message:      pbResp.GetMessage(),
		BatchResults: batchResults,
	}, nil
}
