package dedup

import (
	"bytes"
	"fmt"
	"sync"
	"testing"
	"time"

	"kvdb/internal/protocol"
)

func TestConcurrentRegisterHasOneNewWinnerAndStableCompletedResponse(t *testing.T) {
	t.Parallel()
	const contenders = 32
	cache, err := NewCache(time.Minute, contenders+1)
	if err != nil {
		t.Fatal(err)
	}
	header := protocol.Header{Op: protocol.OpSetNX, ClientID: 100, RequestID: 200, Sequence: 300}
	request := []byte("exact-wire-request")
	start := make(chan struct{})
	type outcome struct {
		result Result
		err    error
		data   []byte
	}
	results := make(chan outcome, contenders)
	var wg sync.WaitGroup
	for i := 0; i < contenders; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			result, data, registerErr := cache.Register(header, request)
			results <- outcome{result: result, data: data, err: registerErr}
		}()
	}
	close(start)
	wg.Wait()
	close(results)

	newCount, inFlightCount := 0, 0
	for result := range results {
		if result.err != nil {
			t.Fatalf("concurrent Register: %v", result.err)
		}
		switch result.result {
		case New:
			newCount++
		case InFlight:
			inFlightCount++
		default:
			t.Fatalf("unexpected result before Complete: %v", result.result)
		}
	}
	if newCount != 1 || inFlightCount != contenders-1 {
		t.Fatalf("concurrent Register results: New=%d InFlight=%d; want 1/%d", newCount, inFlightCount, contenders-1)
	}

	response := []byte("final-serialized-response")
	if err := cache.Complete(header, response); err != nil {
		t.Fatal(err)
	}
	start = make(chan struct{})
	responses := make(chan []byte, contenders)
	for i := 0; i < contenders; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			result, data, registerErr := cache.Register(header, request)
			if registerErr != nil || result != Completed {
				responses <- []byte(fmt.Sprintf("unexpected result=%v err=%v", result, registerErr))
				return
			}
			responses <- data
		}()
	}
	close(start)
	wg.Wait()
	close(responses)
	for data := range responses {
		if !bytes.Equal(data, response) {
			t.Fatalf("completed repeat response=%q, want %q", data, response)
		}
	}
}

func TestConflictDoesNotChangeConcurrentWinner(t *testing.T) {
	t.Parallel()
	cache, err := NewCache(time.Minute, 4)
	if err != nil {
		t.Fatal(err)
	}
	header := protocol.Header{Op: protocol.OpSet, ClientID: 9, RequestID: 10, Sequence: 11}
	original := []byte("winner")
	if result, _, err := cache.Register(header, original); err != nil || result != New {
		t.Fatalf("Register original = %v, %v", result, err)
	}
	if result, _, err := cache.Register(header, []byte("conflict")); err != nil || result != Conflict {
		t.Fatalf("Register conflict = %v, %v", result, err)
	}
	response := []byte("winner-response")
	if err := cache.Complete(header, response); err != nil {
		t.Fatal(err)
	}
	if result, _, err := cache.Register(header, []byte("conflict")); err != nil || result != Conflict {
		t.Fatalf("completed conflict = %v, %v", result, err)
	}
	if result, got, err := cache.Register(header, original); err != nil || result != Completed || !bytes.Equal(got, response) {
		t.Fatalf("winner after conflict = (%v, %q, %v)", result, got, err)
	}
}
