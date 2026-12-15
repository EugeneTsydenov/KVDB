package storage

import (
	"errors"
	"fmt"
	"time"
)

var (
	ErrEmptyTransaction       = errors.New("transaction has no operations")
	ErrInvalidTxArguments     = errors.New("invalid transaction arguments")
	ErrUnsupportedTxOperation = errors.New("unsupported transaction operation")
)

// TxOp identifies an operation supported by the storage transaction API.
type TxOp uint8

const (
	TxGet TxOp = iota
	TxSet
	TxSetNX
	TxDel
	TxTTL
	TxExpire
)

// TxOperation requires a nonempty key. Only SET and SETNX take a value.
// Only SET, SETNX, and EXPIRE take a TTL.
type TxOperation struct {
	Op    TxOp
	Key   string
	Value Value
	TTL   time.Duration
}

// TxResult contains the outcome of the operation at the corresponding index.
// Created reports whether SETNX wrote a value. A skipped SETNX and normal
// outcomes in Err, such as ErrEntryNotFound, let the transaction continue.
type TxResult struct {
	Value   Value
	TTL     time.Duration
	Deleted uint64
	Created bool
	Err     error
}

// ExecuteTransaction validates the entire request before modifying the store.
// A validation error rejects the transaction without applying any changes.
// After validation, operations run in order under one lock and their staged
// changes are committed together. Results are returned in request order. All
// TTL checks and updates use the same instant, captured after acquiring the lock.
func (s *MemoryStore) ExecuteTransaction(ops []TxOperation) ([]TxResult, error) {
	if len(ops) == 0 {
		return nil, ErrEmptyTransaction
	}
	for i, op := range ops {
		if err := validateTxOperation(op); err != nil {
			return nil, fmt.Errorf("transaction operation %d: %w", i+1, err)
		}
	}

	results := make([]TxResult, len(ops))
	writeSet := txWriteSet{
		changes: make(map[string]txChange, len(ops)),
		readEntry: func(key string) (Entry, bool) {
			entry, found := s.entries[key]

			return entry, found
		},
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	now := time.Now()
	for i, op := range ops {
		results[i] = writeSet.execute(op, now)
	}
	for key, change := range writeSet.changes {
		if change.deleted {
			delete(s.entries, key)

			continue
		}
		s.entries[key] = change.entry
	}

	return results, nil
}

//nolint:cyclop
func validateTxOperation(op TxOperation) error {
	if op.Key == "" {
		return fmt.Errorf("%w: key must not be empty", ErrInvalidTxArguments)
	}

	hasValue := op.Value.Type != TypeString || len(op.Value.Data) != 0
	switch op.Op {
	case TxGet, TxDel, TxTTL:
		if hasValue || op.TTL != 0 {
			return fmt.Errorf("%w: operation does not accept a value or TTL", ErrInvalidTxArguments)
		}
	case TxSet, TxSetNX:
		if op.TTL < 0 {
			return ErrTTLInvalid
		}
	case TxExpire:
		if op.TTL <= 0 {
			return ErrTTLInvalid
		}
		if hasValue {
			return fmt.Errorf("%w: EXPIRE does not accept a value", ErrInvalidTxArguments)
		}
	default:
		return fmt.Errorf("%w: %d", ErrUnsupportedTxOperation, op.Op)
	}

	return nil
}

type txChange struct {
	entry   Entry
	deleted bool
}

// txWriteSet overlays changes on entries provided by a locked store.
type txWriteSet struct {
	changes   map[string]txChange
	readEntry func(key string) (Entry, bool)
}

func (tx *txWriteSet) lookup(key string, now time.Time) (Entry, bool) {
	change, staged := tx.changes[key]
	if staged && change.deleted {
		return Entry{}, false
	}

	entry := change.entry
	if !staged {
		var found bool
		entry, found = tx.readEntry(key)
		if !found {
			return Entry{}, false
		}
	}
	if entry.IsExpired(now) {
		tx.changes[key] = txChange{deleted: true}

		return Entry{}, false
	}

	return entry, true
}

func (tx *txWriteSet) execute(op TxOperation, now time.Time) TxResult {
	switch op.Op {
	case TxSet:
		tx.stageValue(op, now)
	case TxSetNX:
		if _, found := tx.lookup(op.Key, now); !found {
			tx.stageValue(op, now)

			return TxResult{Created: true}
		}
	case TxGet:
		entry, found := tx.lookup(op.Key, now)
		if !found {
			return TxResult{Err: ErrEntryNotFound}
		}

		return TxResult{Value: entry.Value.Clone()}
	case TxDel:
		if _, found := tx.lookup(op.Key, now); found {
			tx.changes[op.Key] = txChange{deleted: true}

			return TxResult{Deleted: 1}
		}
	case TxTTL:
		return tx.ttl(op.Key, now)
	case TxExpire:
		return tx.expire(op.Key, op.TTL, now)
	}

	return TxResult{}
}

func (tx *txWriteSet) stageValue(op TxOperation, now time.Time) {
	entry := Entry{Value: op.Value.Clone()}
	if op.TTL > 0 {
		entry.ExpiresAt = now.Add(op.TTL)
	}
	tx.changes[op.Key] = txChange{entry: entry}
}

func (tx *txWriteSet) ttl(key string, now time.Time) TxResult {
	entry, found := tx.lookup(key, now)
	if !found {
		return TxResult{Err: ErrEntryNotFound}
	}
	if entry.ExpiresAt.IsZero() {
		return TxResult{Err: ErrKeyNoTTL}
	}

	return TxResult{TTL: entry.ExpiresAt.Sub(now)}
}

func (tx *txWriteSet) expire(key string, ttl time.Duration, now time.Time) TxResult {
	entry, found := tx.lookup(key, now)
	if !found {
		return TxResult{Err: ErrEntryNotFound}
	}
	entry.ExpiresAt = now.Add(ttl)
	tx.changes[key] = txChange{entry: entry}

	return TxResult{}
}
