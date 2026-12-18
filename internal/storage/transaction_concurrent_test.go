package storage

import (
	"bytes"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"
)

func TestMemoryStore_ConcurrentTransactionsHaveSerializableFinalState(t *testing.T) {
	store := NewMemoryStore()
	const workers = 24
	const iterations = 100
	start := make(chan struct{})
	var wg sync.WaitGroup
	for worker := 0; worker < workers; worker++ {
		worker := worker
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for i := 0; i < iterations; i++ {
				value := []byte(fmt.Sprintf("worker-%d-iteration-%d", worker, i))
				if _, err := store.ExecuteTransaction([]TxOperation{
					txSet("shared:left", value, 0),
					txSet("shared:right", value, 0),
					txSet(fmt.Sprintf("independent:%d", worker), value, 0),
				}); err != nil {
					t.Errorf("ExecuteTransaction: %v", err)
					return
				}
			}
		}()
	}
	close(start)
	wg.Wait()

	left, err := store.Get("shared:left")
	if err != nil {
		t.Fatal(err)
	}
	right, err := store.Get("shared:right")
	if err != nil {
		t.Fatal(err)
	}
	if string(left.Data) != string(right.Data) {
		t.Fatalf("final shared keys differ: left=%q right=%q", left.Data, right.Data)
	}
	for worker := 0; worker < workers; worker++ {
		if _, err := store.Get(fmt.Sprintf("independent:%d", worker)); err != nil {
			t.Errorf("independent key for worker %d: %v", worker, err)
		}
	}
}

func TestMemoryStore_TransactionsRaceWithDeleteExpiredBatch(t *testing.T) {
	store := NewMemoryStore()
	for i := 0; i < 128; i++ {
		key := fmt.Sprintf("expiring:%d", i)
		if err := store.Set(key, NewStringValue([]byte("old")), 2*time.Millisecond); err != nil {
			t.Fatal(err)
		}
	}
	time.Sleep(5 * time.Millisecond) // Ensure the batch contains expired entries before racing it with TX.

	start := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		<-start
		for i := 0; i < 250; i++ {
			store.DeleteExpiredBatch(32)
		}
	}()
	go func() {
		defer wg.Done()
		<-start
		for i := 0; i < 250; i++ {
			key := fmt.Sprintf("live:%d", i%8)
			_, err := store.ExecuteTransaction([]TxOperation{
				txSet(key, []byte("value"), time.Minute),
				txTTL(key),
			})
			if err != nil {
				t.Errorf("ExecuteTransaction: %v", err)
				return
			}
		}
	}()
	close(start)
	wg.Wait()

	for i := 0; i < 8; i++ {
		key := fmt.Sprintf("live:%d", i)
		if _, err := store.Get(key); err != nil {
			t.Errorf("live key %q missing after sweeper race: %v", key, err)
		}
	}
}

func FuzzExecuteTransactionMatchesSequentialModel(f *testing.F) {
	f.Add([]byte{0x00, 'a', 0x20, 'b', 0x41, 'c', 0x62, 'd', 0x83, 'e', 0xa4, 'f'})
	f.Add([]byte{0x20, 0xff, 0x41, 0x00, 0x82, 0x10, 0xc3, 0x11})
	f.Add([]byte{})

	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 32 { // At most sixteen operations per input.
			data = data[:32]
		}
		count := len(data) / 2
		if count == 0 {
			return
		}

		type modelEntry struct {
			value  []byte
			hasTTL bool
		}
		store := NewMemoryStore()
		model := make(map[string]modelEntry)
		ops := make([]TxOperation, count)
		for i := 0; i < count; i++ {
			code, valueByte := data[2*i], data[2*i+1]
			key := fmt.Sprintf("k:%d", code&3)
			ttl := time.Duration(0)
			if valueByte&1 != 0 {
				ttl = time.Hour
			}
			switch (code >> 5) % 6 {
			case 0:
				ops[i] = txGet(key)
			case 1:
				ops[i] = txSet(key, []byte{valueByte}, ttl)
			case 2:
				ops[i] = TxOperation{Op: TxSetNX, Key: key, Value: NewStringValue([]byte{valueByte}), TTL: ttl}
			case 3:
				ops[i] = txDel(key)
			case 4:
				ops[i] = txTTL(key)
			case 5:
				ops[i] = TxOperation{Op: TxExpire, Key: key, TTL: time.Hour}
			}
		}

		results, err := store.ExecuteTransaction(ops)
		if err != nil {
			t.Fatalf("valid generated transaction rejected: %v", err)
		}
		if len(results) != len(ops) {
			t.Fatalf("got %d results for %d operations", len(results), len(ops))
		}
		for i, op := range ops {
			entry, exists := model[op.Key]
			switch op.Op {
			case TxGet:
				if !exists {
					if !errors.Is(results[i].Err, ErrEntryNotFound) {
						t.Fatalf("GET %q error=%v, want ErrEntryNotFound", op.Key, results[i].Err)
					}
				} else if results[i].Err != nil || !bytes.Equal(results[i].Value.Data, entry.value) {
					t.Fatalf("GET %q = (%q, %v), want %q", op.Key, results[i].Value.Data, results[i].Err, entry.value)
				}
			case TxSet:
				model[op.Key] = modelEntry{value: append([]byte(nil), op.Value.Data...), hasTTL: op.TTL > 0}
			case TxSetNX:
				if exists {
					if results[i].Created {
						t.Fatalf("SETNX %q unexpectedly created", op.Key)
					}
				} else {
					if !results[i].Created {
						t.Fatalf("SETNX %q did not create", op.Key)
					}
					model[op.Key] = modelEntry{value: append([]byte(nil), op.Value.Data...), hasTTL: op.TTL > 0}
				}
			case TxDel:
				if exists {
					if results[i].Deleted != 1 {
						t.Fatalf("DEL %q deleted=%d, want 1", op.Key, results[i].Deleted)
					}
					delete(model, op.Key)
				} else if results[i].Deleted != 0 {
					t.Fatalf("DEL %q deleted=%d, want 0", op.Key, results[i].Deleted)
				}
			case TxTTL:
				if !exists {
					if !errors.Is(results[i].Err, ErrEntryNotFound) {
						t.Fatalf("TTL %q error=%v, want ErrEntryNotFound", op.Key, results[i].Err)
					}
				} else if entry.hasTTL {
					if results[i].Err != nil || results[i].TTL <= 0 {
						t.Fatalf("TTL %q = (%v, %v), want a positive TTL", op.Key, results[i].TTL, results[i].Err)
					}
				} else if !errors.Is(results[i].Err, ErrKeyNoTTL) {
					t.Fatalf("TTL %q error=%v, want ErrKeyNoTTL", op.Key, results[i].Err)
				}
			case TxExpire:
				if !exists {
					if !errors.Is(results[i].Err, ErrEntryNotFound) {
						t.Fatalf("EXPIRE %q error=%v, want ErrEntryNotFound", op.Key, results[i].Err)
					}
				} else {
					if results[i].Err != nil {
						t.Fatalf("EXPIRE %q error=%v", op.Key, results[i].Err)
					}
					entry.hasTTL = true
					model[op.Key] = entry
				}
			}
		}
		for i := 0; i < 4; i++ {
			key := fmt.Sprintf("k:%d", i)
			got, getErr := store.Get(key)
			want, exists := model[key]
			if !exists {
				if !errors.Is(getErr, ErrEntryNotFound) {
					t.Fatalf("final Get(%q) error=%v, want ErrEntryNotFound", key, getErr)
				}
				continue
			}
			if getErr != nil || !bytes.Equal(got.Data, want.value) {
				t.Fatalf("final Get(%q) = (%q, %v), want %q", key, got.Data, getErr, want.value)
			}
			gotTTL, ttlErr := store.TTL(key)
			if want.hasTTL {
				if ttlErr != nil || gotTTL <= 0 {
					t.Fatalf("final TTL(%q) = (%v, %v), want positive TTL", key, gotTTL, ttlErr)
				}
			} else if !errors.Is(ttlErr, ErrKeyNoTTL) {
				t.Fatalf("final TTL(%q) error=%v, want ErrKeyNoTTL", key, ttlErr)
			}
		}
	})
}

func TestMemoryStore_ConcurrentOrdinaryCommandsAndTransactions(t *testing.T) {
	store := NewMemoryStore()
	start := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		<-start
		for i := 0; i < 500; i++ {
			value := []byte(fmt.Sprintf("tx-%d", i))
			if _, err := store.ExecuteTransaction([]TxOperation{
				txSet("overlap:a", value, 0),
				txSet("overlap:b", value, 0),
			}); err != nil {
				t.Errorf("ExecuteTransaction: %v", err)
				return
			}
		}
	}()
	go func() {
		defer wg.Done()
		<-start
		for i := 0; i < 500; i++ {
			value := NewStringValue([]byte(fmt.Sprintf("command-%d", i)))
			if err := store.Set("overlap:a", value, 0); err != nil {
				t.Errorf("Set: %v", err)
				return
			}
			if _, err := store.Get("overlap:b"); err != nil && err != ErrEntryNotFound {
				t.Errorf("Get: %v", err)
				return
			}
			store.Del("overlap:b")
		}
	}()
	close(start)
	wg.Wait()
}

func TestMemoryStoreTransactionReadObservesWholeTwoKeyCommit(t *testing.T) {
	store := NewMemoryStore()
	initial := []TxOperation{
		txSet("snapshot:left", []byte("initial"), 0),
		txSet("snapshot:right", []byte("initial"), 0),
	}
	if _, err := store.ExecuteTransaction(initial); err != nil {
		t.Fatal(err)
	}

	const iterations = 1000
	start := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(2)

	go func() {
		defer wg.Done()
		<-start
		for i := 0; i < iterations; i++ {
			value := []byte(fmt.Sprintf("version-%d", i))
			if _, err := store.ExecuteTransaction([]TxOperation{
				txSet("snapshot:left", value, 0),
				txSet("snapshot:right", value, 0),
			}); err != nil {
				t.Errorf("writer ExecuteTransaction: %v", err)
				return
			}
		}
	}()

	go func() {
		defer wg.Done()
		<-start
		for i := 0; i < iterations; i++ {
			results, err := store.ExecuteTransaction([]TxOperation{
				txGet("snapshot:left"),
				txGet("snapshot:right"),
			})
			if err != nil {
				t.Errorf("reader ExecuteTransaction: %v", err)
				return
			}
			if len(results) != 2 || results[0].Err != nil || results[1].Err != nil {
				t.Errorf("reader results = %#v, want two successful GETs", results)
				return
			}
			if !bytes.Equal(results[0].Value.Data, results[1].Value.Data) {
				t.Errorf("single TX observed partial two-key state: left=%q right=%q", results[0].Value.Data, results[1].Value.Data)
				return
			}
		}
	}()

	close(start)
	wg.Wait()
}
