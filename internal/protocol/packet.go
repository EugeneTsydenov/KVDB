package protocol

// Packet carries a request or a response. Exactly one body field must be non-nil.
type Packet struct {
	Version   uint32
	RequestID uint64
	Op        OpCode
	Request   *Request
	Response  *Response
}
