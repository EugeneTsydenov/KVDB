package protocol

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
