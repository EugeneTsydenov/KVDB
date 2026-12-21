package protocol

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
