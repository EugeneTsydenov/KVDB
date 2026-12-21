package protocol

import "kvdb/internal/protocol/pb"

// Packet carries a request or a response. Exactly one body field must be non-nil.
type Packet struct {
	Version   uint32
	RequestID uint64
	Op        OpCode
	Request   *Request
	Response  *Response
}

// PacketFromPb converts a Protobuf packet and its body to a Packet.
func PacketFromPb(data *pb.Packet) (Packet, error) {
	if data == nil {
		return Packet{}, ErrBadRequest
	}

	op, err := OpCodeFromPb(data.GetOp())
	if err != nil {
		return Packet{}, ErrUnknownOpcode
	}
	packet := Packet{
		Version:   data.GetVersion(),
		RequestID: data.GetRequestId(),
		Op:        op,
	}

	switch body := data.GetBody().(type) {
	case *pb.Packet_Request:
		if body == nil {
			return Packet{}, ErrBadRequest
		}
		req, err := RequestFromPb(body.Request)
		if err != nil {
			return Packet{}, err
		}
		packet.Request = &req
	case *pb.Packet_Response:
		if body == nil {
			return Packet{}, ErrBadRequest
		}
		resp, err := ResponseFromPb(body.Response)
		if err != nil {
			return Packet{}, err
		}
		packet.Response = &resp
	default:
		return Packet{}, ErrBadRequest
	}

	return packet, nil
}

// ToPbPacket converts a Packet with exactly one body to a Protobuf packet.
func (packet Packet) ToPbPacket() (*pb.Packet, error) {
	if (packet.Request == nil) == (packet.Response == nil) {
		return nil, ErrBadRequest
	}

	data := &pb.Packet{
		Version:   packet.Version,
		RequestId: packet.RequestID,
		Op:        packet.Op.ToPbOperation(),
	}
	if packet.Request != nil {
		data.Body = &pb.Packet_Request{Request: packet.Request.ToPbRequest()}
	} else {
		data.Body = &pb.Packet_Response{Response: packet.Response.ToPbResponse()}
	}

	return data, nil
}
