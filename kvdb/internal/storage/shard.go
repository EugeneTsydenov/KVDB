package storage

import (
	"errors"
	"regexp"
	"sync"
	"time"
)

var (
	ErrEntryNotFound = errors.New("entry not found")
	ErrTTLInvalid    = errors.New("ttl invalid")
	ErrKeyNoTTL      = errors.New("key has no expiration")
)

// A shard holds some of the store's entries and has its own lock.
type shard struct {
	mu      sync.RWMutex
	entries map[string]Entry
}

func newShard() shard {
	return shard{
		entries: make(map[string]Entry),
	}
}

// The helpers below expect the caller to hold the shard lock.

func (s *shard) set(key string, v Value, ttl time.Duration, now time.Time) {
	entry := Entry{Value: v.Clone()}

	if ttl > 0 {
		entry.ExpiresAt = now.Add(ttl)
	}

	s.entries[key] = entry
}

func (s *shard) setNX(key string, v Value, ttl time.Duration, now time.Time) bool {
	if entry, ok := s.entries[key]; ok && !entry.IsExpired(now) {
		return false
	}

	s.set(key, v, ttl, now)

	return true
}

func (s *shard) get(key string, now time.Time) (Value, error) {
	entry, ok := s.entries[key]
	if !ok || entry.IsExpired(now) {
		return Value{}, ErrEntryNotFound
	}

	return entry.Value.Clone(), nil
}

func (s *shard) ttl(key string, now time.Time) (time.Duration, error) {
	entry, ok := s.entries[key]
	if !ok || entry.IsExpired(now) {
		return 0, ErrEntryNotFound
	}

	if entry.ExpiresAt.IsZero() {
		return 0, ErrKeyNoTTL
	}

	return entry.ExpiresAt.Sub(now), nil
}

func (s *shard) expire(key string, ttl time.Duration, now time.Time) error {
	entry, ok := s.entries[key]
	if !ok {
		return ErrEntryNotFound
	}

	if entry.IsExpired(now) {
		delete(s.entries, key)

		return ErrEntryNotFound
	}

	entry.ExpiresAt = now.Add(ttl)
	s.entries[key] = entry

	return nil
}

func (s *shard) del(key string, now time.Time) bool {
	entry, ok := s.entries[key]
	if !ok {
		return false
	}

	delete(s.entries, key)

	return !entry.IsExpired(now)
}

// Set saves a value and sets its expiration if ttl is positive.
func (s *shard) Set(key string, v Value, ttl time.Duration) error {
	if ttl < 0 {
		return ErrTTLInvalid
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	s.set(key, v, ttl, time.Now())

	return nil
}

// SetNX saves a value only if the key is missing or has expired.
func (s *shard) SetNX(key string, v Value, ttl time.Duration) (bool, error) {
	if ttl < 0 {
		return false, ErrTTLInvalid
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	return s.setNX(key, v, ttl, time.Now()), nil
}

// Get looks up a key and removes it if it has expired.
func (s *shard) Get(key string) (Value, error) {
	s.mu.RLock()
	now := time.Now()
	value, err := s.get(key, now)
	entry, exists := s.entries[key]
	expired := exists && entry.IsExpired(now)
	s.mu.RUnlock()

	if expired {
		s.mu.Lock()
		if entry, ok := s.entries[key]; ok && entry.IsExpired(time.Now()) {
			delete(s.entries, key)
		}
		s.mu.Unlock()
	}

	return value, err
}

// TTL returns the time left before a key expires and removes expired keys it finds.
func (s *shard) TTL(key string) (time.Duration, error) {
	s.mu.RLock()
	now := time.Now()
	remaining, err := s.ttl(key, now)
	entry, exists := s.entries[key]
	expired := exists && entry.IsExpired(now)
	s.mu.RUnlock()

	if expired {
		s.mu.Lock()
		if entry, ok := s.entries[key]; ok && entry.IsExpired(time.Now()) {
			delete(s.entries, key)
		}
		s.mu.Unlock()
	}

	return remaining, err
}

// Expire sets a new expiration time for a key that has not expired.
func (s *shard) Expire(key string, ttl time.Duration) error {
	if ttl <= 0 {
		return ErrTTLInvalid
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	return s.expire(key, ttl, time.Now())
}

// Del removes a key and returns true if the key existed and had not expired.
func (s *shard) Del(key string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.del(key, time.Now())
}

// Keys returns keys that match the pattern and have not expired by the given time.
func (s *shard) Keys(regex *regexp.Regexp, now time.Time) []string {
	s.mu.RLock()
	defer s.mu.RUnlock()

	keys := make([]string, 0)

	for key, entry := range s.entries {
		if !entry.IsExpired(now) && regex.MatchString(key) {
			keys = append(keys, key)
		}
	}

	return keys
}

// DeleteExpiredBatch checks up to sampleSize entries and removes any that
// have expired by the given time. It returns how many it checked and removed.
func (s *shard) DeleteExpiredBatch(
	sampleSize int,
	now time.Time,
) (checked, deleted int) {
	if sampleSize <= 0 {
		return 0, 0
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	for key, entry := range s.entries {
		if checked >= sampleSize {
			break
		}

		checked++

		if entry.IsExpired(now) {
			delete(s.entries, key)
			deleted++
		}
	}

	return checked, deleted
}

// executeTxOperation runs one transaction operation under the caller's write lock.
//
//nolint:cyclop
func (s *shard) executeTxOperation(op TxOperation) TxRes {
	now := time.Now()

	switch op.Op {
	case TxGet:
		value, err := s.get(op.Key, now)
		if errors.Is(err, ErrEntryNotFound) {
			if entry, ok := s.entries[op.Key]; ok && entry.IsExpired(now) {
				delete(s.entries, op.Key)
			}
		}

		return TxRes{Value: value, Err: err}

	case TxSet:
		s.set(op.Key, op.Value, op.TTL, now)

		return TxRes{}

	case TxSetNX:
		created := s.setNX(op.Key, op.Value, op.TTL, now)

		return TxRes{Created: created}

	case TxDel:
		deleted := s.del(op.Key, now)
		if deleted {
			return TxRes{Deleted: 1}
		}

		return TxRes{}

	case TxTTL:
		remaining, err := s.ttl(op.Key, now)
		if errors.Is(err, ErrEntryNotFound) {
			if entry, ok := s.entries[op.Key]; ok && entry.IsExpired(now) {
				delete(s.entries, op.Key)
			}
		}

		return TxRes{TTL: remaining, Err: err}

	case TxExpire:
		return TxRes{
			Err: s.expire(op.Key, op.TTL, now),
		}
	default:
		return TxRes{
			Err: ErrInvalidOperation,
		}
	}
}
