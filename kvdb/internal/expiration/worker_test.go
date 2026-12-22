package expiration

import (
	"context"
	"sync"
	"testing"
	"time"
)

type recordingDeleter struct {
	calls chan int
}

func (d *recordingDeleter) DeleteExpiredBatch(sampleSize int) int {
	d.calls <- sampleSize
	return 0
}

type blockingDeleter struct {
	entered chan int
	release chan struct{}
}

func (d *blockingDeleter) DeleteExpiredBatch(sampleSize int) int {
	d.entered <- sampleSize
	<-d.release
	return 0
}

func TestWorkerWaitsForFirstTickAndUsesConfiguredSampleSize(t *testing.T) {
	t.Parallel()
	const sampleSize = 17
	deleter := &recordingDeleter{calls: make(chan int, 8)}
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Add(1)
	go NewWorker(deleter, sampleSize, 40*time.Millisecond).Start(ctx, &wg)

	select {
	case got := <-deleter.calls:
		t.Fatalf("DeleteExpiredBatch called before first tick: sampleSize=%d", got)
	case <-time.After(10 * time.Millisecond):
	}

	for i := 0; i < 3; i++ {
		select {
		case got := <-deleter.calls:
			if got != sampleSize {
				t.Fatalf("sampleSize = %d, want %d", got, sampleSize)
			}
		case <-time.After(time.Second):
			t.Fatalf("tick %d did not trigger cleanup", i+1)
		}
	}
	cancel()
	finished := make(chan struct{})
	go func() { wg.Wait(); close(finished) }()
	select {
	case <-finished:
	case <-time.After(time.Second):
		t.Fatal("Worker did not stop after cancellation")
	}
	assertNoWorkerCallsAfterReturn(t, deleter.calls, 90*time.Millisecond)
}

func TestWorkerCancellationBeforeFirstTick(t *testing.T) {
	t.Parallel()
	deleter := &recordingDeleter{calls: make(chan int, 1)}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	var wg sync.WaitGroup
	wg.Add(1)
	go NewWorker(deleter, 8, time.Second).Start(ctx, &wg)
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Worker did not return for an already-cancelled context")
	}
	select {
	case got := <-deleter.calls:
		t.Fatalf("cleanup ran after cancellation before the first tick: %d", got)
	default:
	}
}

func TestWorkerCancellationWaitsForInProgressBatchToReturn(t *testing.T) {
	t.Parallel()
	deleter := &blockingDeleter{entered: make(chan int, 8), release: make(chan struct{})}
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Add(1)
	go NewWorker(deleter, 23, 5*time.Millisecond).Start(ctx, &wg)

	select {
	case got := <-deleter.entered:
		if got != 23 {
			t.Fatalf("sampleSize = %d, want 23", got)
		}
	case <-time.After(time.Second):
		t.Fatal("worker did not enter DeleteExpiredBatch")
	}
	cancel()
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
		t.Fatal("Worker returned while DeleteExpiredBatch was still blocked")
	case <-time.After(10 * time.Millisecond):
	}
	close(deleter.release)
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Worker did not finish after batch returned")
	}
	assertNoWorkerCallsAfterReturn(t, deleter.entered, 20*time.Millisecond)
}

func assertNoWorkerCallsAfterReturn(t *testing.T, calls <-chan int, quietPeriod time.Duration) {
	t.Helper()
	// Drain ticks that may have won a simultaneous tick/cancel select before
	// Start returned. Then prove no additional calls happen after return.
	for {
		select {
		case <-calls:
		default:
			timer := time.NewTimer(quietPeriod)
			defer timer.Stop()
			select {
			case sampleSize := <-calls:
				t.Fatalf("DeleteExpiredBatch called after Worker.Start returned (sampleSize=%d)", sampleSize)
			case <-timer.C:
				return
			}
		}
	}
}
