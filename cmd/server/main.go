package main

import (
	"context"
	"flag"
	"log"
	"net/http"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"kvdb/internal/expiration"
	"kvdb/internal/handler"
	"kvdb/internal/server"
	"kvdb/internal/storage"
)

const (
	sampleSize = 256
	shardCnt   = 64
	interval   = 100 * time.Millisecond
)

func main() {
	// Discard the handlers registered by net/http/pprof during import.
	http.DefaultServeMux = http.NewServeMux()
	enablePprof := flag.Bool("pprof", false, "Enable HTTP profiling on 127.0.0.1:6060")
	maxConnections := flag.Int("max-connections",
		server.DefaultMaxConnections,
		"Maximum TCP connections")
	idleTimeout := flag.Duration("idle-timeout", server.DefaultIdleTimeout, "Time allowed to read the next request")
	flag.Parse()

	ctx, stop := signal.NotifyContext(
		context.Background(),
		syscall.SIGINT,
		syscall.SIGTERM,
	)
	store := storage.NewMemoryStore(shardCnt)

	h, err := handler.New(store)
	if err != nil {
		log.Fatalf("create handler: %v", err)
	}

	srv, err := server.NewWithConfig(":9000", h, server.Config{
		MaxConnections: *maxConnections,
		IdleTimeout:    *idleTimeout,
	})
	if err != nil {
		log.Fatalf("create server: %v", err)
	}
	defer srv.Close()

	var stopPprof func()
	if *enablePprof {
		stopPprof, err = startPprof()
		if err != nil {
			log.Printf("start pprof: %v", err)
		}
	}

	worker := expiration.NewWorker(store, sampleSize, interval)
	var workerWG sync.WaitGroup
	workerWG.Add(1)
	go worker.Start(ctx, &workerWG)
	defer func() {
		stop()
		if stopPprof != nil {
			stopPprof()
		}
		workerWG.Wait()
	}()

	log.Println("KVDB TCP server listening on :9000")

	if err := srv.Serve(ctx); err != nil {
		log.Printf("server stopped with error: %v", err)
	}
}
