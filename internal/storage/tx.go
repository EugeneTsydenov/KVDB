package storage

import (
	"sort"
	"time"
)

// TxOp identifies the command to run.
type TxOp uint8

// These commands can run inside a transaction.
const (
	TxGet TxOp = iota
	TxSet
	TxSetNX
	TxDel
	TxTTL
	TxExpire
)

// TxOperation holds a command and its arguments.
type TxOperation struct {
	Op    TxOp
	Key   string
	Value Value
	TTL   time.Duration
}

// TxRes holds the result or error of one command.
type TxRes struct {
	Value   Value
	TTL     time.Duration
	Deleted uint64
	Created bool
	Err     error
}

// ExecuteTx checks all commands before running any of them.
// It locks the shards the commands use and returns results in command order.
func (s *MemoryStore) ExecuteTx(
	ops []TxOperation,
) ([]TxRes, error) {
	for _, op := range ops {
		if err := ValidateTxOperation(op); err != nil {
			return nil, err
		}
	}

	indices := make([]int, 0, len(ops))
	seen := make(map[int]struct{}, len(ops))

	for _, op := range ops {
		index := s.shardIndex(op.Key)

		if _, exists := seen[index]; exists {
			continue
		}

		seen[index] = struct{}{}
		indices = append(indices, index)
	}

	// Lock shards in the same order in every transaction to avoid deadlocks.
	sort.Ints(indices)

	for _, index := range indices {
		s.shards[index].mu.Lock()
	}

	defer func() {
		for i := len(indices) - 1; i >= 0; i-- {
			s.shards[indices[i]].mu.Unlock()
		}
	}()

	results := make([]TxRes, len(ops))

	for i, op := range ops {
		sh := &s.shards[s.shardIndex(op.Key)]
		results[i] = sh.executeTxOperation(op)
	}

	return results, nil
}
