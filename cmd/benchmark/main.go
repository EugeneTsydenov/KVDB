package main

import (
	"errors"
	"flag"
	"fmt"
	"math"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"kvdb/internal/client"
	"kvdb/internal/protocol"
)

const (
	defaultAddr      = "127.0.0.1:9000"
	defaultClients   = 10
	defaultRequests  = 100_000
	defaultReadRatio = 80
	uniform          = "uniform"
	hotspot          = "hotspot"
	maxKeys          = 1024
	percent          = 100
)

type config struct {
	addr         string
	clients      int
	requests     int
	readRatio    int
	distribution string
}

type workerResult struct {
	latencies  []time.Duration
	successes  int
	connectErr error
	requestErr error
}

func main() {
	var cfg config
	flag.StringVar(&cfg.addr, "addr", defaultAddr, "KVDB server address")
	flag.IntVar(&cfg.clients, "clients", defaultClients, "Number of parallel clients")
	flag.IntVar(&cfg.requests, "requests", defaultRequests, "Total number of requests")
	flag.IntVar(&cfg.readRatio, "read-ratio", defaultReadRatio, "Percentage of GET requests (0–100)")
	flag.StringVar(&cfg.distribution, "distribution", uniform, "Key distribution (uniform or hotspot)")
	flag.Parse()

	if flag.NArg() != 0 {
		fmt.Fprintln(os.Stderr, "error: unexpected positional arguments")
		//nolint:mnd
		os.Exit(2)
	}
	if err := cfg.validate(); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		//nolint:mnd
		os.Exit(2)
	}
	if err := run(cfg); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func (cfg config) validate() error {
	switch {
	case strings.TrimSpace(cfg.addr) == "":
		return errors.New("-addr must not be empty")
	case cfg.clients <= 0:
		return errors.New("-clients must be positive")
	case cfg.requests <= 0:
		return errors.New("-requests must be positive")
	case cfg.readRatio < 0 || cfg.readRatio > percent:
		return errors.New("-read-ratio must be between 0 and 100")
	case cfg.distribution != uniform && cfg.distribution != hotspot:
		return fmt.Errorf("invalid -distribution %q: expected %s or %s", cfg.distribution, uniform, hotspot)
	default:
		return nil
	}
}

func run(cfg config) error {
	value := []byte("benchmark-value")
	keyCount := min(cfg.requests, maxKeys)
	if cfg.distribution == hotspot {
		keyCount = 1
	}
	keys, err := prepareKeys(cfg.addr, keyCount, value)
	if err != nil {
		return err
	}

	workers := min(cfg.clients, cfg.requests)
	results := make([]workerResult, workers)
	start := make(chan struct{})
	var ready, finished sync.WaitGroup
	ready.Add(workers)
	finished.Add(workers)

	perWorker := cfg.requests / workers
	remainder := cfg.requests % workers
	for worker := range workers {
		first := worker*perWorker + min(worker, remainder)
		count := perWorker
		if worker < remainder {
			count++
		}

		go func() {
			defer finished.Done()

			conn, err := client.New(cfg.addr, client.DefaultTimeout)
			ready.Done()
			if err != nil {
				results[worker].connectErr = err

				return
			}
			defer func() {
				_ = conn.Close()
			}()

			<-start
			results[worker] = runWorker(conn, keys, value, first, count, cfg.readRatio)
		}()
	}

	ready.Wait()
	begin := time.Now()
	close(start)
	finished.Wait()
	elapsed := time.Since(begin)

	//nolint:forbidigo
	fmt.Printf("Distribution: %s\n", cfg.distribution)
	printResults(cfg.requests, results, elapsed)

	return nil
}

func prepareKeys(addr string, count int, value []byte) ([][]byte, error) {
	conn, err := client.New(addr, client.DefaultTimeout)
	if err != nil {
		return nil, fmt.Errorf("connect for key preparation: %w", err)
	}
	defer func() {
		_ = conn.Close()
	}()

	prefix := fmt.Sprintf("kvdb:benchmark:%d:%d:", os.Getpid(), time.Now().UnixNano())
	keys := make([][]byte, count)
	items := make([]protocol.BatchItem, count)
	for i := range keys {
		keys[i] = []byte(fmt.Sprintf("%s%d", prefix, i))
		items[i] = protocol.BatchItem{Op: protocol.OpSet, Key: keys[i], Value: value}
	}

	resp, err := conn.Do(protocol.Packet{
		Op:      protocol.OpBatch,
		Request: &protocol.Request{BatchItems: items},
	})
	if err != nil {
		return nil, fmt.Errorf("prepare keys: %w", err)
	}
	if resp.Status != protocol.StatusOK {
		return nil, fmt.Errorf("prepare keys: server returned %s", resp.Status)
	}
	for i, result := range resp.BatchResults {
		if result.Status != protocol.StatusOK {
			return nil, fmt.Errorf("prepare key %q: server returned %s", keys[i], result.Status)
		}
	}

	return keys, nil
}

func runWorker(conn *client.Client, keys [][]byte, value []byte, first, count, readRatio int) workerResult {
	var result workerResult
	// Continue the global read mix at the first request assigned to this worker.
	readBudget := (first % percent) * readRatio % percent
	for i := first; i < first+count; i++ {
		packet := protocol.Packet{
			Op:      protocol.OpSet,
			Request: &protocol.Request{Key: keys[i%len(keys)], Value: value},
		}
		readBudget += readRatio
		if readBudget >= percent {
			readBudget -= percent
			packet.Op = protocol.OpGet
			packet.Request.Value = nil
		}

		start := time.Now()
		resp, err := conn.Do(packet)
		result.latencies = append(result.latencies, time.Since(start))
		if err != nil {
			result.requestErr = err

			break
		}
		if resp.Status == protocol.StatusOK {
			result.successes++
		}
	}

	return result
}

func printResults(requests int, results []workerResult, elapsed time.Duration) {
	var latencies []time.Duration
	var successes, timeouts, connectErrors, exchangeErrors int
	for _, result := range results {
		latencies = append(latencies, result.latencies...)
		successes += result.successes
		if result.connectErr != nil {
			connectErrors++
		}
		if result.requestErr != nil {
			exchangeErrors++
			if errors.Is(result.requestErr, client.ErrRequestTimeout) {
				timeouts++
			}
		}
	}

	attempted := len(latencies)
	//nolint:forbidigo
	fmt.Printf("Requests: %d\nSuccessful: %d\nFailed: %d\n", requests, successes, requests-successes)
	//nolint:forbidigo
	fmt.Printf("Attempted: %d\nNot attempted: %d\n", attempted, requests-attempted)
	//nolint:forbidigo
	fmt.Printf("Connection errors: %d\nRequest timeouts: %d\nOther exchange errors: %d\nNon-OK responses: %d\n",
		connectErrors, timeouts, exchangeErrors-timeouts, attempted-successes-exchangeErrors)

	var throughput float64
	if elapsed > 0 {
		throughput = float64(attempted) / elapsed.Seconds()
	}
	//nolint:forbidigo
	fmt.Printf("Duration: %s\nThroughput: %.2f requests/sec\n", elapsed, throughput)
	printLatencies(latencies)
}

func printLatencies(latencies []time.Duration) {
	if len(latencies) == 0 {
		//nolint:forbidigo
		fmt.Println("Latency: no attempts")

		return
	}

	slices.Sort(latencies)
	var sum float64
	for _, latency := range latencies {
		sum += float64(latency)
	}

	//nolint:forbidigo,mnd
	fmt.Printf("Latency: min=%s avg=%s p50=%s p95=%s p99=%s max=%s\n",
		latencies[0], time.Duration(sum/float64(len(latencies))),
		percentile(latencies, 50), percentile(latencies, 95), percentile(latencies, 99),
		latencies[len(latencies)-1])
}

func percentile(sorted []time.Duration, rank int) time.Duration {
	index := int(math.Ceil(float64(len(sorted))*float64(rank)/percent)) - 1

	return sorted[index]
}
