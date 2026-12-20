package storage

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"kvdb/internal/expiration"
)

func TestExpirationWorkerPhysicallyDeletesExpiredEntriesDuringConcurrentAccess(t *testing.T) {
	t.Parallel()
	store := NewMemoryStore(8)
	sh := store.shardFor("expired-without-read")
	sh.mu.Lock()
	sh.entries["expired-without-read"] = Entry{
		Value:     NewStringValue([]byte("expired")),
		ExpiresAt: time.Now().Add(-time.Second),
	}
	sh.mu.Unlock()
	if err := store.Set("permanent", NewStringValue([]byte("alive")), 0); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	var workerWG sync.WaitGroup
	workerWG.Add(1)
	go expiration.NewWorker(store, 512, 2*time.Millisecond).Start(ctx, &workerWG)

	var loadWG sync.WaitGroup
	for worker := 0; worker < 4; worker++ {
		worker := worker
		loadWG.Add(1)
		go func() {
			defer loadWG.Done()
			for i := 0; i < 100; i++ {
				key := fmt.Sprintf("concurrent:%d:%d", worker, i)
				if err := store.Set(key, NewStringValue([]byte("value")), time.Second); err != nil {
					t.Errorf("Set(%q): %v", key, err)
					return
				}
				if _, err := store.Get(key); err != nil {
					t.Errorf("Get(%q): %v", key, err)
					return
				}
			}
		}()
	}
	loadWG.Wait()

	deadline := time.Now().Add(time.Second)
	physicallyRemoved := false
	for time.Now().Before(deadline) {
		sh.mu.RLock()
		_, exists := sh.entries["expired-without-read"]
		sh.mu.RUnlock()
		if !exists {
			physicallyRemoved = true
			break
		}
		time.Sleep(time.Millisecond)
	}
	cancel()
	workerDone := make(chan struct{})
	go func() { workerWG.Wait(); close(workerDone) }()
	select {
	case <-workerDone:
	case <-time.After(time.Second):
		t.Fatal("expiration worker did not stop")
	}
	if !physicallyRemoved {
		t.Fatal("expired entry remained in the map; lazy Get is not evidence of batch cleanup")
	}
	checkValue(t, store, "permanent", "alive")
}
