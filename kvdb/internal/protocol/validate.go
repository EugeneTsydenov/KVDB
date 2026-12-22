package protocol

import "kvdb/internal/protocol/pb"

func ValidatePacket(packet *pb.Packet) error {
	if packet == nil || packet.GetRequestId() == 0 {
		return ErrBadRequest
	}

	return validateBody(packet)
}

func validateBody(packet *pb.Packet) error {
	body := packet.GetBody()
	if body == nil {
		return ErrBadRequest
	}

	op, err := OpCodeFromPb(packet.GetOp())
	if err != nil {
		return ErrUnknownOpcode
	}

	switch body := body.(type) {
	case *pb.Packet_Request:
		if body == nil {
			return ErrBadRequest
		}

		return ValidateRequest(op, body.Request)
	case *pb.Packet_Response:
		if body == nil {
			return ErrBadRequest
		}

		return ValidateResponse(op, body.Response)
	default:
		return ErrBadRequest
	}
}
