package storage

import (
	"bytes"
	"fmt"
	"sync"
	"testing"
)

func TestMemoryStore_SetNXExactlyOneConcurrentWinner(t *testing.T) {
	t.Parallel()
	const contenders = 32

	store := NewMemoryStore(8)
	start := make(chan struct{})
	results := make(chan []byte, contenders)
	errs := make(chan error, contenders)
	var wg sync.WaitGroup

	for i := 0; i < contenders; i++ {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			value := []byte(fmt.Sprintf("candidate-%02d", i))
			<-start
			created, err := store.SetNX("single-winner", NewStringValue(value), 0)
			if err != nil {
				errs <- fmt.Errorf("SetNX candidate %d: %w", i, err)
				return
			}
			if created {
				results <- value
			}
		}()
	}

	close(start)
	wg.Wait()
	close(results)
	close(errs)
	for err := range errs {
		t.Error(err)
	}

	var winner []byte
	winners := 0
	for value := range results {
		winners++
		winner = bytes.Clone(value)
	}
	if winners != 1 {
		t.Fatalf("concurrent SetNX winners = %d, want exactly one", winners)
	}

	got, err := store.Get("single-winner")
	if err != nil {
		t.Fatalf("Get winner: %v", err)
	}
	if !bytes.Equal(got.Data, winner) {
		t.Fatalf("stored value %q differs from successful SetNX value %q", got.Data, winner)
	}
}
