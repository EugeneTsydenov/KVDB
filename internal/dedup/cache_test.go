package dedup

import (
	"bytes"
	"errors"
	"testing"
	"time"

	"kvdb/internal/protocol"
)

func testHeader(clientID, requestID uint64) protocol.Header {
	return protocol.Header{Op: protocol.OpSet, ClientID: clientID, RequestID: requestID, Sequence: uint32(requestID)}
}

func TestCacheStateTransitionsAndCachedResponse(t *testing.T) {
	t.Parallel()
	cache, err := NewCache(time.Minute, 8)
	if err != nil {
		t.Fatal(err)
	}
	header := testHeader(1, 1)
	request := []byte("encoded-request")

	result, response, err := cache.Register(header, request)
	if err != nil || result != New || response != nil {
		t.Fatalf("first Register = (%v, %q, %v), want (New, nil, nil)", result, response, err)
	}
	result, response, err = cache.Register(header, request)
	if err != nil || result != InFlight || response != nil {
		t.Fatalf("duplicate Register before Complete = (%v, %q, %v), want (InFlight, nil, nil)", result, response, err)
	}

	encodedResponse := []byte{0x0a, 0x02, 0x08, 0x01}
	if err := cache.Complete(header, encodedResponse); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	result, response, err = cache.Register(header, request)
	if err != nil || result != Completed || !bytes.Equal(response, encodedResponse) {
		t.Fatalf("Register after Complete = (%v, %x, %v), want Completed with original bytes", result, response, err)
	}
}

func TestCacheDetectsConflictBeforeAndAfterComplete(t *testing.T) {
	t.Parallel()
	cache, _ := NewCache(time.Minute, 8)
	header := testHeader(2, 9)
	if result, _, err := cache.Register(header, []byte("request-a")); err != nil || result != New {
		t.Fatalf("initial Register = %v, %v", result, err)
	}
	if result, _, err := cache.Register(header, []byte("request-b")); err != nil || result != Conflict {
		t.Fatalf("conflict before Complete = %v, %v", result, err)
	}
	if err := cache.Complete(header, []byte("response")); err != nil {
		t.Fatal(err)
	}
	if result, _, err := cache.Register(header, []byte("request-b")); err != nil || result != Conflict {
		t.Fatalf("conflict after Complete = %v, %v", result, err)
	}
	if result, got, err := cache.Register(header, []byte("request-a")); err != nil || result != Completed || string(got) != "response" {
		t.Fatalf("original request after conflict = (%v, %q, %v)", result, got, err)
	}
}

func TestSameRequestIDWithDifferentClientIDIsIndependent(t *testing.T) {
	t.Parallel()
	cache, _ := NewCache(time.Minute, 8)
	first := testHeader(10, 5)
	second := testHeader(11, 5)
	for _, header := range []protocol.Header{first, second} {
		result, _, err := cache.Register(header, []byte("same-payload"))
		if err != nil || result != New {
			t.Fatalf("Register(%#v) = %v, %v, want New", header, result, err)
		}
	}
	if got := cache.Len(); got != 2 {
		t.Fatalf("Len = %d, want 2 independent entries", got)
	}
}

func TestCacheFullStillServesKnownRequest(t *testing.T) {
	t.Parallel()
	cache, _ := NewCache(time.Minute, 1)
	known := testHeader(1, 1)
	if result, _, err := cache.Register(known, []byte("known")); err != nil || result != New {
		t.Fatalf("known Register = %v, %v", result, err)
	}
	result, _, err := cache.Register(testHeader(1, 2), []byte("new"))
	if result != New || !errors.Is(err, ErrCacheFull) {
		t.Fatalf("new ID at capacity = (%v, %v), want New/ErrCacheFull", result, err)
	}
	if err := cache.Complete(known, []byte("cached-original")); err != nil {
		t.Fatal(err)
	}
	result, response, err := cache.Register(known, []byte("known"))
	if err != nil || result != Completed || string(response) != "cached-original" {
		t.Fatalf("exact completed repeat at capacity = (%v, %q, %v), want cached response", result, response, err)
	}
}

func TestCompleteWithoutEntryAndDoubleComplete(t *testing.T) {
	t.Parallel()
	cache, _ := NewCache(time.Minute, 2)
	header := testHeader(3, 4)
	if err := cache.Complete(header, []byte("response")); !errors.Is(err, ErrEntryNotFound) {
		t.Fatalf("Complete without Register = %v, want ErrEntryNotFound", err)
	}
	if result, _, err := cache.Register(header, []byte("request")); err != nil || result != New {
		t.Fatalf("Register = %v, %v", result, err)
	}
	if err := cache.Complete(header, []byte("response")); err != nil {
		t.Fatal(err)
	}
	if err := cache.Complete(header, []byte("second")); !errors.Is(err, ErrAlreadyCompleted) {
		t.Fatalf("second Complete = %v, want ErrAlreadyCompleted", err)
	}
}

func TestAbortRemovesOnlyInFlightEntry(t *testing.T) {
	t.Parallel()
	cache, _ := NewCache(time.Minute, 4)
	inFlight := testHeader(4, 1)
	completed := testHeader(4, 2)
	if _, _, err := cache.Register(inFlight, []byte("one")); err != nil {
		t.Fatal(err)
	}
	if _, _, err := cache.Register(completed, []byte("two")); err != nil {
		t.Fatal(err)
	}
	if err := cache.Complete(completed, []byte("done")); err != nil {
		t.Fatal(err)
	}
	cache.Abort(inFlight)
	cache.Abort(completed)
	if got := cache.Len(); got != 1 {
		t.Fatalf("Len after Abort = %d, want only Completed entry to remain", got)
	}
	if result, _, err := cache.Register(completed, []byte("two")); err != nil || result != Completed {
		t.Fatalf("completed entry after Abort = %v, %v", result, err)
	}
	if result, _, err := cache.Register(inFlight, []byte("one")); err != nil || result != New {
		t.Fatalf("aborted entry re-registration = %v, %v, want New", result, err)
	}
}

func TestCacheClonesRequestResponseAndReturnedBuffers(t *testing.T) {
	t.Parallel()
	cache, _ := NewCache(time.Minute, 4)
	header := testHeader(5, 6)
	originalRequest := []byte("request")
	inputRequest := bytes.Clone(originalRequest)
	if _, _, err := cache.Register(header, inputRequest); err != nil {
		t.Fatal(err)
	}
	inputRequest[0] = 'X'

	originalResponse := []byte("serialized-response")
	inputResponse := bytes.Clone(originalResponse)
	if err := cache.Complete(header, inputResponse); err != nil {
		t.Fatal(err)
	}
	inputResponse[0] = 'Y'

	result, returned, err := cache.Register(header, originalRequest)
	if err != nil || result != Completed || !bytes.Equal(returned, originalResponse) {
		t.Fatalf("cached response = (%v, %q, %v), want original bytes", result, returned, err)
	}
	returned[0] = 'Z'
	result, returnedAgain, err := cache.Register(header, originalRequest)
	if err != nil || result != Completed || !bytes.Equal(returnedAgain, originalResponse) {
		t.Fatalf("mutating returned buffer changed cache: (%v, %q, %v)", result, returnedAgain, err)
	}
}

func TestRetentionStartsAtCompleteAndExpiresAtBoundary(t *testing.T) {
	t.Parallel()
	const retention = 500 * time.Millisecond
	cache, _ := NewCache(retention, 2)
	header := testHeader(6, 7)
	if _, _, err := cache.Register(header, []byte("request")); err != nil {
		t.Fatal(err)
	}
	time.Sleep(retention + 50*time.Millisecond)
	if err := cache.Complete(header, []byte("response")); err != nil {
		t.Fatal(err)
	}
	// The entry must remain available for the full retention period after
	// Complete, not merely for the period after Register.
	time.Sleep(100 * time.Millisecond)
	if result, _, err := cache.Register(header, []byte("request")); err != nil || result != Completed {
		t.Fatalf("entry expired before retention elapsed: result=%v err=%v", result, err)
	}
	time.Sleep(retention + 50*time.Millisecond)
	if result, _, err := cache.Register(header, []byte("request")); err != nil || result != New {
		t.Fatalf("entry was not released after retention: result=%v err=%v", result, err)
	}
}

func TestRetentionDoesNotEvictInFlightEntries(t *testing.T) {
	t.Parallel()
	cache, _ := NewCache(100*time.Millisecond, 1)
	header := testHeader(7, 8)
	if result, _, err := cache.Register(header, []byte("in-flight")); err != nil || result != New {
		t.Fatalf("Register = %v, %v", result, err)
	}
	time.Sleep(150 * time.Millisecond)
	result, _, err := cache.Register(testHeader(7, 9), []byte("new"))
	if result != New || !errors.Is(err, ErrCacheFull) {
		t.Fatalf("InFlight entry was evicted by TTL: result=%v err=%v", result, err)
	}
}

func TestNewCacheRejectsInvalidConfiguration(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name       string
		ttl        time.Duration
		maxEntries int
	}{
		{name: "zero ttl", ttl: 0, maxEntries: 1},
		{name: "negative ttl", ttl: -time.Second, maxEntries: 1},
		{name: "zero capacity", ttl: time.Second, maxEntries: 0},
		{name: "negative capacity", ttl: time.Second, maxEntries: -1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cache, err := NewCache(tc.ttl, tc.maxEntries)
			if cache != nil || !errors.Is(err, ErrInvalidConfig) {
				t.Fatalf("NewCache(%v, %d) = (%v, %v), want nil/ErrInvalidConfig", tc.ttl, tc.maxEntries, cache, err)
			}
		})
	}
}
