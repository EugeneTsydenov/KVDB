package protocol

import (
	"kvdb/internal/protocol/pb"

	"google.golang.org/protobuf/proto"
)

// Encode serializes a packet to Protobuf.
func Encode(packet *pb.Packet) ([]byte, error) {
	if packet == nil {
		return nil, ErrBadRequest
	}

	return proto.Marshal(packet)
}

// Decode deserializes a Protobuf packet.
func Decode(data []byte) (*pb.Packet, error) {
	if len(data) == 0 {
		return nil, ErrBadRequest
	}

	packet := new(pb.Packet)
	if err := proto.Unmarshal(data, packet); err != nil {
		return nil, err
	}

	return packet, nil
}
