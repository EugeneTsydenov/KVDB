package dedup

import (
	"crypto/sha256"
	"errors"
	"sync"
	"time"

	"kvdb/internal/protocol"
)

const (
	DefaultTTL        = 60 * time.Second
	DefaultMaxEntries = 100_000
)

var (
	ErrCacheFull        = errors.New("deduplication cache full")
	ErrEntryNotFound    = errors.New("deduplication entry not found")
	ErrAlreadyCompleted = errors.New("request already completed")
	ErrInvalidConfig    = errors.New("invalid deduplication configuration")
)

type Key struct {
	ClientID  uint64
	RequestID uint64
}

type Result uint8

const (
	New Result = iota
	InFlight
	Completed
	Conflict
)

type entry struct {
	fingerprint [32]byte
	response    []byte
	completed   bool
	expiresAt   time.Time
}

type Cache struct {
	mu         sync.Mutex
	entries    map[Key]*entry
	ttl        time.Duration
	maxEntries int
}

func NewCache(ttl time.Duration, maxEntries int) (*Cache, error) {
	if ttl <= 0 || maxEntries <= 0 {
		return nil, ErrInvalidConfig
	}

	return &Cache{
		entries:    make(map[Key]*entry),
		ttl:        ttl,
		maxEntries: maxEntries,
	}, nil
}

// Register atomically registers a request or detects a duplicate.
// A completed duplicate returns a copy of the cached response.
func (c *Cache) Register(
	header protocol.Header,
	request []byte,
) (Result, []byte, error) {
	key := keyFromHeader(header)
	fingerprint := sha256.Sum256(request)

	c.mu.Lock()
	defer c.mu.Unlock()

	now := time.Now()

	//nolint:nestif
	if e, ok := c.entries[key]; ok {
		if e.completed && !now.Before(e.expiresAt) {
			delete(c.entries, key)
		} else {
			if e.fingerprint != fingerprint {
				return Conflict, nil, nil
			}

			if !e.completed {
				return InFlight, nil, nil
			}

			return Completed, cloneBytes(e.response), nil
		}
	}

	if len(c.entries) >= c.maxEntries {
		c.removeExpired(now)
	}

	if len(c.entries) >= c.maxEntries {
		return New, nil, ErrCacheFull
	}

	c.entries[key] = &entry{
		fingerprint: fingerprint,
	}

	return New, nil, nil
}

// Complete stores the final serialized response.
// The entry remains available for the configured retention period.
func (c *Cache) Complete(
	header protocol.Header,
	response []byte,
) error {
	key := keyFromHeader(header)

	c.mu.Lock()
	defer c.mu.Unlock()

	e, ok := c.entries[key]
	if !ok {
		return ErrEntryNotFound
	}

	if e.completed {
		return ErrAlreadyCompleted
	}

	e.response = cloneBytes(response)
	e.completed = true
	e.expiresAt = time.Now().Add(c.ttl)

	return nil
}

// Abort removes an unfinished request.
// It must only be used when re-execution is known to be safe.
func (c *Cache) Abort(header protocol.Header) {
	key := keyFromHeader(header)

	c.mu.Lock()
	defer c.mu.Unlock()

	if e, ok := c.entries[key]; ok && !e.completed {
		delete(c.entries, key)
	}
}

// Len returns the current number of entries,
// including entries awaiting cleanup.
func (c *Cache) Len() int {
	c.mu.Lock()
	defer c.mu.Unlock()

	return len(c.entries)
}

// removeExpired removes expired completed entries.
// The caller must hold c.mu.
func (c *Cache) removeExpired(now time.Time) {
	for key, e := range c.entries {
		if e.completed && !now.Before(e.expiresAt) {
			delete(c.entries, key)
		}
	}
}

func keyFromHeader(header protocol.Header) Key {
	return Key{
		ClientID:  header.ClientID,
		RequestID: header.RequestID,
	}
}

func cloneBytes(data []byte) []byte {
	return append([]byte(nil), data...)
}
