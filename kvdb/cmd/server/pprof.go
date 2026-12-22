package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/http/pprof"
	"runtime"
	"time"
)

const (
	pprofAddr            = "127.0.0.1:6060"
	pprofShutdownTimeout = 5 * time.Second
	mutexProfileRate     = 10
	blockProfileRate     = 10_000
)

func startPprof() (func(), error) {
	listener, err := net.Listen("tcp", pprofAddr)
	if err != nil {
		return nil, fmt.Errorf("listen on %s: %w", pprofAddr, err)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /debug/pprof/", pprof.Index)
	mux.HandleFunc("GET /debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("GET /debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("GET /debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("GET /debug/pprof/trace", pprof.Trace)

	prevMutexRate := runtime.SetMutexProfileFraction(mutexProfileRate)
	runtime.SetBlockProfileRate(blockProfileRate)

	server := &http.Server{Handler: mux}
	done := make(chan struct{})
	log.Printf("pprof HTTP server listening on http://%s/debug/pprof/", pprofAddr)
	go func() {
		defer close(done)
		if err := server.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Printf("serve pprof: %v", err)
		}
	}()

	return func() {
		defer runtime.SetMutexProfileFraction(prevMutexRate)
		defer runtime.SetBlockProfileRate(0)
		ctx, cancel := context.WithTimeout(context.Background(), pprofShutdownTimeout)
		defer cancel()

		if err := server.Shutdown(ctx); err != nil {
			log.Printf("shut down pprof: %v", err)
			if err := server.Close(); err != nil {
				log.Printf("close pprof: %v", err)
			}
		}
		<-done
	}, nil
}
