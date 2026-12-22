package storage

import (
	"errors"
	"fmt"
	"hash/fnv"
	"regexp"
	"sort"
	"sync/atomic"
	"time"
)

var ErrInvalidPattern = errors.New("invalid pattern")

const defaultShardCnt = 16

// MemoryStore keeps keys and values in memory across several shards.
type MemoryStore struct {
	cursor atomic.Uint64
	shards []shard
}

// NewMemoryStore creates an empty store with the given number of shards.
func NewMemoryStore(shardCnt int) *MemoryStore {
	if shardCnt <= 0 {
		shardCnt = defaultShardCnt
	}

	shards := make([]shard, 0, shardCnt)
	for range shardCnt {
		shards = append(shards, newShard())
	}

	return &MemoryStore{
		shards: shards,
	}
}

func (s *MemoryStore) shardIndex(key string) int {
	h := fnv.New64a()
	_, _ = h.Write([]byte(key))

	return int(h.Sum64() % uint64(len(s.shards)))
}

// shardFor uses the key's hash to pick a shard.
func (s *MemoryStore) shardFor(key string) *shard {
	h := fnv.New64a()
	_, _ = h.Write([]byte(key))

	index := h.Sum64() % uint64(len(s.shards))

	return &s.shards[index]
}

// Set saves a value for a key.
func (s *MemoryStore) Set(key string, v Value, ttl time.Duration) error {
	return s.shardFor(key).Set(key, v, ttl)
}

// SetNX saves a value only if the key is missing or has expired.
func (s *MemoryStore) SetNX(key string, v Value, ttl time.Duration) (bool, error) {
	return s.shardFor(key).SetNX(key, v, ttl)
}

// Get returns the value for a key. If the key has expired, Get removes it.
func (s *MemoryStore) Get(key string) (Value, error) {
	return s.shardFor(key).Get(key)
}

// TTL returns how much time is left before the key expires.
func (s *MemoryStore) TTL(key string) (time.Duration, error) {
	return s.shardFor(key).TTL(key)
}

// Expire sets a new expiration time for a key that has not expired.
func (s *MemoryStore) Expire(key string, ttl time.Duration) error {
	return s.shardFor(key).Expire(key, ttl)
}

// Keys returns a sorted list of matching, unexpired keys from all shards.
// It returns ErrInvalidPattern if the pattern is invalid.
func (s *MemoryStore) Keys(pattern string) ([]string, error) {
	regex, err := regexp.Compile(pattern)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidPattern, err)
	}

	now := time.Now()
	keys := make([]string, 0)

	for i := range s.shards {
		keys = append(keys, s.shards[i].Keys(regex, now)...)
	}

	sort.Strings(keys)

	return keys, nil
}

// Del removes a key and reports whether it was still active.
func (s *MemoryStore) Del(key string) bool {
	return s.shardFor(key).Del(key)
}

// DeleteExpiredBatch checks up to sampleSize entries in total across the shards.
// Each call with a positive sampleSize starts at the next shard in rotation.
// It returns the number of expired entries it removes.
func (s *MemoryStore) DeleteExpiredBatch(sampleSize int) int {
	if sampleSize <= 0 {
		return 0
	}

	now := time.Now()

	count := len(s.shards)
	start := int(s.cursor.Add(1)-1) % count

	remaining := sampleSize
	deleted := 0

	for offset := range count {
		index := (start + offset) % count

		checked, removed := s.shards[index].DeleteExpiredBatch(remaining, now)

		remaining -= checked
		deleted += removed

		if remaining == 0 {
			break
		}
	}

	return deleted
}
