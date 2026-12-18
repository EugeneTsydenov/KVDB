package storage

import (
	"bytes"
	"errors"
	"testing"
	"time"
)

func txSet(key string, value []byte, ttl time.Duration) TxOperation {
	return TxOperation{Op: TxSet, Key: key, Value: NewStringValue(value), TTL: ttl}
}

func txGet(key string) TxOperation { return TxOperation{Op: TxGet, Key: key} }
func txDel(key string) TxOperation { return TxOperation{Op: TxDel, Key: key} }
func txTTL(key string) TxOperation { return TxOperation{Op: TxTTL, Key: key} }

func requireStoredValue(t *testing.T, store *MemoryStore, key string, want []byte) {
	t.Helper()
	got, err := store.Get(key)
	if err != nil {
		t.Fatalf("Get(%q): %v", key, err)
	}
	if got.Type != TypeString || !bytes.Equal(got.Data, want) {
		t.Fatalf("Get(%q) = %#v, want string %q", key, got, want)
	}
}

func requireMissing(t *testing.T, store *MemoryStore, key string) {
	t.Helper()
	if got, err := store.Get(key); !errors.Is(err, ErrEntryNotFound) {
		t.Fatalf("Get(%q) = (%#v, %v), want ErrEntryNotFound", key, got, err)
	}
}

func TestMemoryStore_ExecuteTransaction_DeleteOldAndCreateNew(t *testing.T) {
	t.Parallel()
	store := NewMemoryStore()
	for _, key := range []string{"old:1", "old:2"} {
		if err := store.Set(key, NewStringValue([]byte("old")), 0); err != nil {
			t.Fatal(err)
		}
	}

	ops := []TxOperation{
		txDel("old:1"),
		txDel("old:2"),
		txSet("new:1", []byte("one"), 0),
		txSet("new:2", []byte("two"), 0),
	}
	results, err := store.ExecuteTransaction(ops)
	if err != nil {
		t.Fatalf("ExecuteTransaction: %v", err)
	}
	if len(results) != len(ops) {
		t.Fatalf("got %d results for %d operations", len(results), len(ops))
	}
	if results[0].Deleted != 1 || results[1].Deleted != 1 {
		t.Fatalf("delete results = (%d, %d), want (1, 1)", results[0].Deleted, results[1].Deleted)
	}
	for i, key := range []string{"old:1", "old:2"} {
		if results[i].Err != nil {
			t.Errorf("result %d: unexpected error: %v", i, results[i].Err)
		}
		requireMissing(t, store, key)
	}
	requireStoredValue(t, store, "new:1", []byte("one"))
	requireStoredValue(t, store, "new:2", []byte("two"))
}

func TestMemoryStore_ExecuteTransaction_ReadYourWritesAndResultOrder(t *testing.T) {
	t.Parallel()
	store := NewMemoryStore()
	ops := []TxOperation{
		txSet("k", []byte("one"), 0),
		txGet("k"),
		{Op: TxSetNX, Key: "k", Value: NewStringValue([]byte("must-not-replace"))},
		txSet("k", []byte("two"), 0),
		txGet("k"),
		txDel("k"),
		txGet("k"),
		{Op: TxSetNX, Key: "k", Value: NewStringValue([]byte("three"))},
		txDel("k"),
		txDel("k"),
	}
	results, err := store.ExecuteTransaction(ops)
	if err != nil {
		t.Fatal(err)
	}
	if len(results) != len(ops) {
		t.Fatalf("got %d results, want %d", len(results), len(ops))
	}
	checks := []struct {
		index int
		value string
	}{
		{index: 1, value: "one"},
		{index: 4, value: "two"},
	}
	for _, check := range checks {
		if got := string(results[check.index].Value.Data); got != check.value {
			t.Errorf("result[%d].Value = %q, want %q", check.index, got, check.value)
		}
	}
	if results[2].Created {
		t.Error("SETNX after SET reported Created=true")
	}
	if results[5].Deleted != 1 || !errors.Is(results[6].Err, ErrEntryNotFound) {
		t.Errorf("DEL/GET after DEL results = %#v / %#v", results[5], results[6])
	}
	if !results[7].Created || results[8].Deleted != 1 || results[9].Deleted != 0 {
		t.Errorf("SETNX and repeated DEL results = %#v", results[7:])
	}
	requireMissing(t, store, "k")
}

func TestMemoryStore_ExecuteTransaction_ValidationPreventsPartialChanges(t *testing.T) {
	t.Parallel()
	store := NewMemoryStore()
	if err := store.Set("stable", NewStringValue([]byte("before")), 0); err != nil {
		t.Fatal(err)
	}

	invalidTransactions := []struct {
		name    string
		ops     []TxOperation
		wantErr error
	}{
		{name: "empty", wantErr: ErrEmptyTransaction},
		{name: "unknown operation after valid SET", ops: []TxOperation{txSet("created", []byte("no"), 0), {Op: TxOp(255), Key: "bad"}}, wantErr: ErrUnsupportedTxOperation},
		{name: "empty key after valid SET", ops: []TxOperation{txSet("created", []byte("no"), 0), {Op: TxSet, Key: "", Value: NewStringValue([]byte("bad"))}}, wantErr: ErrInvalidTxArguments},
		{name: "negative SET TTL", ops: []TxOperation{txSet("created", []byte("no"), 0), txSet("bad", []byte("x"), -time.Millisecond)}, wantErr: ErrTTLInvalid},
		{name: "zero EXPIRE TTL", ops: []TxOperation{txSet("created", []byte("no"), 0), {Op: TxExpire, Key: "stable"}}, wantErr: ErrTTLInvalid},
		{name: "GET cannot take a value", ops: []TxOperation{txSet("created", []byte("no"), 0), {Op: TxGet, Key: "stable", Value: NewStringValue([]byte("unexpected"))}}, wantErr: ErrInvalidTxArguments},
		{name: "DEL cannot take TTL", ops: []TxOperation{txSet("created", []byte("no"), 0), {Op: TxDel, Key: "stable", TTL: time.Second}}, wantErr: ErrInvalidTxArguments},
	}
	for _, tc := range invalidTransactions {
		t.Run(tc.name, func(t *testing.T) {
			_, err := store.ExecuteTransaction(tc.ops)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("ExecuteTransaction error = %v, want %v", err, tc.wantErr)
			}
			requireStoredValue(t, store, "stable", []byte("before"))
			requireMissing(t, store, "created")
		})
	}
	if _, err := store.ExecuteTransaction(nil); !errors.Is(err, ErrEmptyTransaction) {
		t.Errorf("empty transaction error = %v, want ErrEmptyTransaction", err)
	}
}

func TestMemoryStore_ExecuteTransaction_SetNXAndDeleteMissingOrExpired(t *testing.T) {
	t.Parallel()
	store := NewMemoryStore()
	if err := store.Set("existing", NewStringValue([]byte("original")), 0); err != nil {
		t.Fatal(err)
	}
	if err := store.Set("expired", NewStringValue([]byte("stale")), time.Millisecond); err != nil {
		t.Fatal(err)
	}
	waitPastTTL(t, time.Millisecond)

	results, err := store.ExecuteTransaction([]TxOperation{
		{Op: TxSetNX, Key: "existing", Value: NewStringValue([]byte("replacement"))},
		{Op: TxSetNX, Key: "missing", Value: NewStringValue([]byte("created"))},
		{Op: TxSetNX, Key: "expired", Value: NewStringValue([]byte("fresh"))},
		txDel("missing"),
		txDel("missing"),
		txDel("expired"),
	})
	if err != nil {
		t.Fatal(err)
	}
	if results[0].Created || !results[1].Created || !results[2].Created {
		t.Fatalf("SETNX results = %#v", results[:3])
	}
	requireStoredValue(t, store, "existing", []byte("original"))
	if results[3].Deleted != 1 || results[4].Deleted != 0 || results[5].Deleted != 1 {
		t.Fatalf("DEL results = %#v", results[3:])
	}
	requireMissing(t, store, "missing")
	requireMissing(t, store, "expired")
}

func TestMemoryStore_ExecuteTransaction_TTLAndExpireSemantics(t *testing.T) {
	t.Parallel()
	store := NewMemoryStore()
	const initialTTL = 5 * time.Second
	const replacementTTL = 9 * time.Second

	if err := store.Set("permanent", NewStringValue([]byte("p")), 0); err != nil {
		t.Fatal(err)
	}
	results, err := store.ExecuteTransaction([]TxOperation{
		txTTL("permanent"),
		txSet("short-lived", []byte("v"), initialTTL),
		txTTL("short-lived"),
		{Op: TxExpire, Key: "permanent", TTL: initialTTL},
		txTTL("permanent"),
		{Op: TxExpire, Key: "short-lived", TTL: replacementTTL},
		txTTL("short-lived"),
		txTTL("missing"),
		{Op: TxExpire, Key: "missing", TTL: time.Second},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !errors.Is(results[0].Err, ErrKeyNoTTL) {
		t.Errorf("TTL on permanent key error = %v, want ErrKeyNoTTL", results[0].Err)
	}
	if results[2].TTL != initialTTL || results[4].TTL != initialTTL || results[6].TTL != replacementTTL {
		t.Errorf("same-transaction TTL results = (%v, %v, %v), want (%v, %v, %v)",
			results[2].TTL, results[4].TTL, results[6].TTL, initialTTL, initialTTL, replacementTTL)
	}
	if !errors.Is(results[7].Err, ErrEntryNotFound) || !errors.Is(results[8].Err, ErrEntryNotFound) {
		t.Errorf("missing TTL/EXPIRE results = %#v / %#v", results[7], results[8])
	}

	if err := store.Set("will-expire", NewStringValue([]byte("old")), time.Millisecond); err != nil {
		t.Fatal(err)
	}
	waitPastTTL(t, time.Millisecond)
	expiredResults, err := store.ExecuteTransaction([]TxOperation{
		txGet("will-expire"), txTTL("will-expire"), txDel("will-expire"),
		{Op: TxExpire, Key: "will-expire", TTL: time.Second},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !errors.Is(expiredResults[0].Err, ErrEntryNotFound) || !errors.Is(expiredResults[1].Err, ErrEntryNotFound) || expiredResults[2].Deleted != 0 || !errors.Is(expiredResults[3].Err, ErrEntryNotFound) {
		t.Errorf("expired-key results = %#v", expiredResults)
	}
}

func TestMemoryStore_ExecuteTransaction_EmptyBinaryAndNoAliasing(t *testing.T) {
	t.Parallel()
	store := NewMemoryStore()
	input := []byte{0x00, 0xff, 0x10, 0x00}
	results, err := store.ExecuteTransaction([]TxOperation{
		txSet("binary", input, 0),
		txSet("empty", []byte{}, 0),
		txGet("binary"),
		txGet("empty"),
	})
	if err != nil {
		t.Fatal(err)
	}
	input[0] = 0x7f
	if !bytes.Equal(results[2].Value.Data, []byte{0x00, 0xff, 0x10, 0x00}) {
		t.Fatalf("GET result changed with input buffer: %v", results[2].Value.Data)
	}
	results[2].Value.Data[1] = 0x01
	requireStoredValue(t, store, "binary", []byte{0x00, 0xff, 0x10, 0x00})
	requireStoredValue(t, store, "empty", []byte{})
}

func waitPastTTL(t *testing.T, ttl time.Duration) {
	t.Helper()
	timer := time.NewTimer(ttl + 10*time.Millisecond)
	defer timer.Stop()
	<-timer.C
}
