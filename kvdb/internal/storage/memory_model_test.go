package storage

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand"
	"testing"
)

func TestMemoryStoreMatchesReferenceModel(t *testing.T) {
	t.Parallel()
	const seed int64 = 20261202
	const operations = 750

	rng := rand.New(rand.NewSource(seed))
	store := NewMemoryStore(8)
	model := make(map[string][]byte)
	keys := []string{"a", "b", "c", "binary", "empty", "shared", "z"}

	for index := 0; index < operations; index++ {
		key := keys[rng.Intn(len(keys))]
		op := rng.Intn(4)
		switch op {
		case 0: // SET
			value := randomModelValue(rng)
			if err := store.Set(key, NewStringValue(value), 0); err != nil {
				t.Fatalf("seed=%d operation=%d SET(%q): %v", seed, index, key, err)
			}
			model[key] = bytes.Clone(value)
		case 1: // SETNX
			value := randomModelValue(rng)
			created, err := store.SetNX(key, NewStringValue(value), 0)
			if err != nil {
				t.Fatalf("seed=%d operation=%d SETNX(%q): %v", seed, index, key, err)
			}
			_, exists := model[key]
			if created == exists {
				t.Fatalf("seed=%d operation=%d SETNX(%q) created=%v, model exists=%v", seed, index, key, created, exists)
			}
			if created {
				model[key] = bytes.Clone(value)
			}
		case 2: // GET
			got, err := store.Get(key)
			want, exists := model[key]
			if !exists {
				if !errors.Is(err, ErrEntryNotFound) {
					t.Fatalf("seed=%d operation=%d GET(%q) error=%v, want ErrEntryNotFound", seed, index, key, err)
				}
			} else if err != nil || got.Type != TypeString || !bytes.Equal(got.Data, want) {
				t.Fatalf("seed=%d operation=%d GET(%q) = (%#v, %v), model=%x", seed, index, key, got, err, want)
			}
		case 3: // DEL
			_, exists := model[key]
			if deleted := store.Del(key); deleted != exists {
				t.Fatalf("seed=%d operation=%d DEL(%q)=%v, model exists=%v", seed, index, key, deleted, exists)
			}
			delete(model, key)
		}

		// Check the complete observable state after every command, not only
		// the key touched by the current operation.
		for _, checkKey := range keys {
			got, err := store.Get(checkKey)
			want, exists := model[checkKey]
			if !exists {
				if !errors.Is(err, ErrEntryNotFound) {
					t.Fatalf("seed=%d operation=%d state GET(%q) error=%v, want ErrEntryNotFound", seed, index, checkKey, err)
				}
				continue
			}
			if err != nil || got.Type != TypeString || !bytes.Equal(got.Data, want) {
				t.Fatalf("seed=%d operation=%d state GET(%q) = (%#v, %v), model=%x", seed, index, checkKey, got, err, want)
			}
		}
	}
}

func randomModelValue(rng *rand.Rand) []byte {
	length := rng.Intn(17)
	if length == 0 && rng.Intn(2) == 0 {
		return nil
	}
	value := make([]byte, length)
	if _, err := rng.Read(value); err != nil {
		panic(fmt.Sprintf("math/rand read failed: %v", err))
	}
	return value
}
