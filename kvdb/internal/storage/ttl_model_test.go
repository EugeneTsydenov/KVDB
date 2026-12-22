package storage

import (
	"errors"
	"math/rand"
	"testing"
	"testing/synctest"
	"time"
)

func TestStorageTTLModel(t *testing.T) {
	for _, seed := range []int64{139, 136, 9223372036854775807} {
		synctest.Test(t, func(t *testing.T) {
			rng := rand.New(rand.NewSource(seed))
			store := NewMemoryStore(64)
			type record struct {
				value string
				until int
			}
			model := map[string]record{}
			keys := []string{"a", "b", "binary\x00", "shared"}
			tick := 0
			for step := range 600 {
				advance := rng.Intn(4)
				time.Sleep(time.Duration(advance) * time.Millisecond) // Advance synctest's virtual clock.
				tick += advance
				for key, entry := range model {
					if entry.until > 0 && entry.until <= tick {
						delete(model, key)
					}
				}
				key := keys[rng.Intn(len(keys))]
				value := string([]byte{byte(rng.Intn(256)), 0})
				ttl := rng.Intn(8)
				after := 0
				if ttl > 0 {
					after = tick + ttl
				}
				_, exists := model[key]
				duration := time.Duration(ttl) * time.Millisecond
				switch rng.Intn(5) {
				case 0:
					if err := store.Set(key, NewStringValue([]byte(value)), duration); err != nil {
						t.Fatalf("seed=%d step=%d SET: %v", seed, step, err)
					}
					model[key] = record{value, after}
				case 1:
					made, err := store.SetNX(key, NewStringValue([]byte(value)), duration)
					if err != nil || made == exists {
						t.Fatalf("seed=%d step=%d SETNX %v, %v with exists=%v", seed, step, made, err, exists)
					}
					if made {
						model[key] = record{value, after}
					}
				case 2:
					if got := store.Del(key); got != exists {
						t.Fatalf("seed=%d step=%d DEL=%v, want %v", seed, step, got, exists)
					}
					delete(model, key)
				case 3:
					err := store.Expire(key, duration)
					var want error
					switch {
					case ttl == 0:
						want = ErrTTLInvalid
					case !exists:
						want = ErrEntryNotFound
					default:
						model[key] = record{model[key].value, after}
					}
					if !errors.Is(err, want) {
						t.Fatalf("seed=%d step=%d EXPIRE=%v, want %v", seed, step, err, want)
					}
				case 4:
					store.DeleteExpiredBatch(32)
				}
				for _, key := range keys {
					v, err := store.Get(key)
					ttlGot, ttlErr := store.TTL(key)
					want, exists := model[key]
					switch {
					case !exists:
						if !errors.Is(err, ErrEntryNotFound) || !errors.Is(ttlErr, ErrEntryNotFound) {
							t.Fatalf("seed=%d step=%d %q should be absent, GET=%v TTL=%v", seed, step, key, err, ttlErr)
						}
					case want.until == 0:
						if err != nil || string(v.Data) != want.value || !errors.Is(ttlErr, ErrKeyNoTTL) {
							t.Fatalf("seed=%d step=%d %q should persist as %q: %q, %v, TTL %v", seed, step, key, want.value, v.Data, err, ttlErr)
						}
					default:
						if err != nil || string(v.Data) != want.value || ttlErr != nil || ttlGot != time.Duration(want.until-tick)*time.Millisecond {
							t.Fatalf("seed=%d step=%d %q got %q, %v, TTL %s %v, model %+v tick %d", seed, step, key, v.Data, err, ttlGot, ttlErr, want, tick)
						}
					}
				}
			}
		})
	}
}
