package main

import (
	"context"
	"log"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"kvdb/internal/dedup"
	"kvdb/internal/expiration"
	"kvdb/internal/handler"
	"kvdb/internal/server"
	"kvdb/internal/storage"
)

const (
	sampleSize = 256
	interval   = 100 * time.Millisecond
)

func main() {
	ctx, stop := signal.NotifyContext(
		context.Background(),
		syscall.SIGINT,
		syscall.SIGTERM,
	)
	store := storage.NewMemoryStore()

	h, err := handler.New(store)
	if err != nil {
		log.Fatalf("create handler: %v", err)
	}

	cache, err := dedup.NewCache(
		dedup.DefaultTTL,
		dedup.DefaultMaxEntries,
	)
	if err != nil {
		log.Fatalf("create deduplication cache: %v", err)
	}

	srv, err := server.New(":9000", h, cache)
	if err != nil {
		log.Fatalf("create server: %v", err)
	}
	defer srv.Close()

	worker := expiration.NewWorker(store, sampleSize, interval)
	var workerWG sync.WaitGroup
	workerWG.Add(1)
	go worker.Start(ctx, &workerWG)
	defer func() {
		stop()
		workerWG.Wait()
	}()

	log.Println("KVDB UDP server listening on :9000")

	if err := srv.Serve(ctx); err != nil {
		log.Printf("server stopped with error: %v", err)
	}
}
