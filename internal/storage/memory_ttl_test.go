package storage

import (
	"errors"
	"testing"
	"time"
)

func TestMemoryStore_SetTTL(t *testing.T) {
	t.Parallel()

	store := NewMemoryStore(8)

	ttl := time.Minute

	if err := store.Set(
		"key",
		NewStringValue([]byte("first")),
		ttl,
	); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}

	checkValue(t, store, "key", "first")

	if err := store.Set(
		"key",
		NewStringValue([]byte("second")),
		ttl,
	); err != nil {
		t.Fatalf("Set overwrite: unexpected error: %v", err)
	}

	checkValue(t, store, "key", "second")

	gotTTL, err := store.TTL("key")
	if err != nil {
		t.Fatalf("TTL: unexpected error: %v", err)
	}

	if gotTTL <= 0 || gotTTL > ttl {
		t.Fatalf("TTL = %v, want (0, %v]", gotTTL, ttl)
	}
}

func TestMemoryStore_Set_InvalidTTL(t *testing.T) {
	t.Parallel()

	store := NewMemoryStore(8)
	if err := store.Set("key", NewStringValue([]byte("original")), 0); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}

	invalidTTLs := []time.Duration{
		-time.Second,
	}

	for _, ttl := range invalidTTLs {
		if err := store.Set(
			"key",
			NewStringValue([]byte("replacement")),
			ttl,
		); !errors.Is(err, ErrTTLInvalid) {
			t.Errorf(
				"Set with ttl %v: got error %v, want ErrTTLInvalid",
				ttl,
				err,
			)
		}

		checkValue(t, store, "key", "original")
	}
}

func TestMemoryStore_Expire(t *testing.T) {
	t.Parallel()

	store := NewMemoryStore(8)

	if err := store.Set("key", NewStringValue([]byte("value")), 0); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}

	ttl := time.Minute

	if err := store.Expire("key", ttl); err != nil {
		t.Fatalf("Expire: unexpected error: %v", err)
	}

	gotTTL, err := store.TTL("key")
	if err != nil {
		t.Fatalf("TTL after Expire: unexpected error: %v", err)
	}

	if gotTTL <= 0 || gotTTL > ttl {
		t.Fatalf("TTL = %v, want (0, %v]", gotTTL, ttl)
	}

	if err := store.Expire("key", 0); !errors.Is(err, ErrTTLInvalid) {
		t.Errorf(
			"Expire with zero TTL: got %v, want ErrTTLInvalid",
			err,
		)
	}

	if err := store.Expire("missing", ttl); !errors.Is(err, ErrEntryNotFound) {
		t.Errorf(
			"Expire on missing key: got %v, want ErrEntryNotFound",
			err,
		)
	}

	store.shardFor("expired").entries["expired"] = Entry{
		Value:     NewStringValue([]byte("old")),
		ExpiresAt: time.Now().Add(-time.Second),
	}

	if err := store.Expire("expired", ttl); !errors.Is(err, ErrEntryNotFound) {
		t.Errorf(
			"Expire on expired key: got %v, want ErrEntryNotFound",
			err,
		)
	}

	if _, exists := store.shardFor("expired").entries["expired"]; exists {
		t.Error("Expire: expired entry was not removed")
	}
}

func TestMemoryStore_TTL(t *testing.T) {
	t.Parallel()

	store := NewMemoryStore(8)

	if _, err := store.TTL("missing"); !errors.Is(err, ErrEntryNotFound) {
		t.Errorf(
			"TTL on missing key: got %v, want ErrEntryNotFound",
			err,
		)
	}

	if err := store.Set("permanent", NewStringValue([]byte("value")), 0); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}

	if _, err := store.TTL("permanent"); !errors.Is(err, ErrKeyNoTTL) {
		t.Errorf(
			"TTL on permanent key: got %v, want ErrKeyNoTTL",
			err,
		)
	}

	ttl := time.Minute

	if err := store.Set(
		"expiring",
		NewStringValue([]byte("value")),
		ttl,
	); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}

	gotTTL, err := store.TTL("expiring")
	if err != nil {
		t.Fatalf("TTL on expiring key: unexpected error: %v", err)
	}

	if gotTTL <= 0 || gotTTL > ttl {
		t.Fatalf("TTL = %v, want (0, %v]", gotTTL, ttl)
	}

	store.shardFor("expired").entries["expired"] = Entry{
		Value:     NewStringValue([]byte("old")),
		ExpiresAt: time.Now().Add(-time.Second),
	}

	if _, err := store.TTL("expired"); !errors.Is(err, ErrEntryNotFound) {
		t.Errorf(
			"TTL on expired key: got %v, want ErrEntryNotFound",
			err,
		)
	}

	if _, exists := store.shardFor("expired").entries["expired"]; exists {
		t.Error("TTL: expired entry was not removed")
	}
}

func TestMemoryStore_LazyCleanup(t *testing.T) {
	t.Parallel()

	store := NewMemoryStore(8)

	store.shardFor("expired").entries["expired"] = Entry{
		Value:     NewStringValue([]byte("old")),
		ExpiresAt: time.Now().Add(-time.Second),
	}

	if _, err := store.Get("expired"); !errors.Is(err, ErrEntryNotFound) {
		t.Fatalf(
			"Get on expired key: got %v, want ErrEntryNotFound",
			err,
		)
	}

	if _, exists := store.shardFor("expired").entries["expired"]; exists {
		t.Error("Get: expired entry was not removed")
	}
}

func TestMemoryStore_DeleteExpiredBatch(t *testing.T) {
	t.Parallel()

	store := NewMemoryStore(8)

	store.shardFor("expired1").entries["expired1"] = Entry{
		Value:     NewStringValue([]byte("old1")),
		ExpiresAt: time.Now().Add(-time.Second),
	}

	store.shardFor("expired2").entries["expired2"] = Entry{
		Value:     NewStringValue([]byte("old2")),
		ExpiresAt: time.Now().Add(-time.Second),
	}

	if err := store.Set(
		"valid",
		NewStringValue([]byte("value")),
		time.Hour,
	); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}

	deleted := store.DeleteExpiredBatch(100)

	if deleted != 2 {
		t.Fatalf("DeleteExpiredBatch = %d, want 2", deleted)
	}

	if _, exists := store.shardFor("expired1").entries["expired1"]; exists {
		t.Error("expired1 was not deleted")
	}

	if _, exists := store.shardFor("expired2").entries["expired2"]; exists {
		t.Error("expired2 was not deleted")
	}

	if _, exists := store.shardFor("valid").entries["valid"]; !exists {
		t.Error("valid entry was unexpectedly deleted")
	}

	if deleted := store.DeleteExpiredBatch(100); deleted != 0 {
		t.Errorf("second DeleteExpiredBatch = %d, want 0", deleted)
	}
}
