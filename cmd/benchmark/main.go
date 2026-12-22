// Package main provides a benchmark tool for the rate limiter.
package main

import (
	"context"
	"flag"
	"fmt"
	"math"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Owen-Richards/distributed-rate-limiter/internal/limiter"
	"github.com/Owen-Richards/distributed-rate-limiter/internal/storage"
)

type benchmarkResult struct {
	Algorithm        string
	TotalRequests    int64
	AllowedRequests  int64
	RejectedRequests int64
	Duration         time.Duration
	OpsPerSecond     float64
	Latencies        []time.Duration
	P50              time.Duration
	P90              time.Duration
	P95              time.Duration
	P99              time.Duration
	AvgLatency       time.Duration
	MinLatency       time.Duration
	MaxLatency       time.Duration
}

func main() {
	// Parse flags
	redisAddr := flag.String("redis", "localhost:6379", "Redis address")
	duration := flag.Duration("duration", 10*time.Second, "Benchmark duration")
	concurrency := flag.Int("concurrency", 100, "Number of concurrent workers")
	rate := flag.Int64("rate", 1000, "Rate limit (requests per window)")
	window := flag.Duration("window", time.Second, "Rate limit window")
	algorithm := flag.String("algorithm", "all", "Algorithm to benchmark (token_bucket, sliding_window_log, sliding_window_counter, fixed_window, all)")
	useMemory := flag.Bool("memory", false, "Use in-memory storage instead of Redis")
	flag.Parse()

	fmt.Println("===============================================")
	fmt.Println("  Distributed Rate Limiter Benchmark")
	fmt.Println("===============================================")
	fmt.Printf("Duration:    %v\n", *duration)
	fmt.Printf("Concurrency: %d workers\n", *concurrency)
	fmt.Printf("Rate Limit:  %d requests per %v\n", *rate, *window)
	fmt.Printf("Storage:     %s\n", map[bool]string{true: "memory", false: "redis"}[*useMemory])
	fmt.Println("===============================================")
	fmt.Println()

	// Initialize storage
	var store storage.Storage
	var err error

	if *useMemory {
		store = storage.NewMemoryStorage()
	} else {
		store, err = storage.NewRedisStorage(storage.RedisConfig{
			Addr:     *redisAddr,
			PoolSize: *concurrency * 2,
		})
		if err != nil {
			fmt.Printf("Error: Failed to connect to Redis: %v\n", err)
			fmt.Println("Falling back to in-memory storage...")
			store = storage.NewMemoryStorage()
		}
	}
	defer store.Close()

	// Configuration for rate limiter
	cfg := limiter.Config{
		Rate:      *rate,
		Window:    *window,
		BurstSize: *rate / 10,
		KeyPrefix: "bench:",
	}
	if cfg.BurstSize < 10 {
		cfg.BurstSize = 10
	}

	// Algorithms to benchmark
	algorithms := []string{"token_bucket", "sliding_window_log", "sliding_window_counter", "fixed_window"}
	if *algorithm != "all" {
		algorithms = []string{*algorithm}
	}

	results := make([]benchmarkResult, 0, len(algorithms))

	for _, algo := range algorithms {
		fmt.Printf("Benchmarking %s...\n", algo)

		// Create rate limiter
		var rl limiter.RateLimiter
		switch algo {
		case "token_bucket":
			rl = limiter.NewTokenBucket(store, cfg)
		case "sliding_window_log":
			rl = limiter.NewSlidingWindowLog(store, cfg)
		case "sliding_window_counter":
			rl = limiter.NewSlidingWindowCounter(store, cfg)
		case "fixed_window":
			rl = limiter.NewFixedWindow(store, cfg)
		default:
			fmt.Printf("Unknown algorithm: %s\n", algo)
			continue
		}

		result := runBenchmark(rl, algo, *duration, *concurrency)
		results = append(results, result)

		// Reset for next benchmark
		rl.Reset(context.Background(), "benchmark-key")
		rl.Close()

		fmt.Println()
	}

	// Print results
	printResults(results)
	printASCIIChart(results)
}

func runBenchmark(rl limiter.RateLimiter, algorithm string, duration time.Duration, concurrency int) benchmarkResult {
	ctx, cancel := context.WithTimeout(context.Background(), duration)
	defer cancel()

	var totalOps int64
	var allowedOps int64
	var rejectedOps int64

	latencies := make([]time.Duration, 0, 100000)
	var latenciesMu sync.Mutex

	var wg sync.WaitGroup
	start := time.Now()

	for i := 0; i < concurrency; i++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()

			key := fmt.Sprintf("benchmark-key-%d", workerID%10)
			localLatencies := make([]time.Duration, 0, 1000)

			for {
				select {
				case <-ctx.Done():
					latenciesMu.Lock()
					latencies = append(latencies, localLatencies...)
					latenciesMu.Unlock()
					return
				default:
					opStart := time.Now()
					result, err := rl.Allow(context.Background(), key)
					opDuration := time.Since(opStart)

					if err == nil {
						atomic.AddInt64(&totalOps, 1)
						if result.Allowed {
							atomic.AddInt64(&allowedOps, 1)
						} else {
							atomic.AddInt64(&rejectedOps, 1)
						}
						localLatencies = append(localLatencies, opDuration)
					}
				}
			}
		}(i)
	}

	wg.Wait()
	elapsed := time.Since(start)

	// Calculate statistics
	sort.Slice(latencies, func(i, j int) bool {
		return latencies[i] < latencies[j]
	})

	var avgLatency time.Duration
	if len(latencies) > 0 {
		var sum time.Duration
		for _, l := range latencies {
			sum += l
		}
		avgLatency = sum / time.Duration(len(latencies))
	}

	result := benchmarkResult{
		Algorithm:        algorithm,
		TotalRequests:    totalOps,
		AllowedRequests:  allowedOps,
		RejectedRequests: rejectedOps,
		Duration:         elapsed,
		OpsPerSecond:     float64(totalOps) / elapsed.Seconds(),
		Latencies:        latencies,
		AvgLatency:       avgLatency,
	}

	if len(latencies) > 0 {
		result.MinLatency = latencies[0]
		result.MaxLatency = latencies[len(latencies)-1]
		result.P50 = percentile(latencies, 50)
		result.P90 = percentile(latencies, 90)
		result.P95 = percentile(latencies, 95)
		result.P99 = percentile(latencies, 99)
	}

	return result
}

func percentile(sorted []time.Duration, p float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	index := int(math.Ceil(p/100*float64(len(sorted)))) - 1
	if index < 0 {
		index = 0
	}
	if index >= len(sorted) {
		index = len(sorted) - 1
	}
	return sorted[index]
}

func printResults(results []benchmarkResult) {
	fmt.Println()
	fmt.Println("===============================================")
	fmt.Println("  Benchmark Results")
	fmt.Println("===============================================")
	fmt.Println()

	// Header
	fmt.Printf("%-25s %12s %12s %12s %12s\n", "Algorithm", "Ops/sec", "Allowed", "Rejected", "Avg Latency")
	fmt.Println(repeatStr("-", 85))

	for _, r := range results {
		fmt.Printf("%-25s %12.0f %12d %12d %12s\n",
			r.Algorithm,
			r.OpsPerSecond,
			r.AllowedRequests,
			r.RejectedRequests,
			r.AvgLatency.Round(time.Microsecond),
		)
	}

	fmt.Println()
	fmt.Println("Latency Percentiles:")
	fmt.Println(repeatStr("-", 85))
	fmt.Printf("%-25s %12s %12s %12s %12s %12s\n", "Algorithm", "Min", "P50", "P90", "P95", "P99")
	fmt.Println(repeatStr("-", 85))

	for _, r := range results {
		fmt.Printf("%-25s %12s %12s %12s %12s %12s\n",
			r.Algorithm,
			r.MinLatency.Round(time.Microsecond),
			r.P50.Round(time.Microsecond),
			r.P90.Round(time.Microsecond),
			r.P95.Round(time.Microsecond),
			r.P99.Round(time.Microsecond),
		)
	}

	fmt.Println()
}

func printASCIIChart(results []benchmarkResult) {
	if len(results) == 0 {
		return
	}

	fmt.Println("Throughput Comparison (ops/sec):")
	fmt.Println(repeatStr("-", 60))

	// Find max for scaling
	var maxOps float64
	for _, r := range results {
		if r.OpsPerSecond > maxOps {
			maxOps = r.OpsPerSecond
		}
	}

	barWidth := 40
	for _, r := range results {
		barLen := int(r.OpsPerSecond / maxOps * float64(barWidth))
		bar := repeatStr("=", barLen)
		fmt.Printf("%-20s |%s| %.0f\n", r.Algorithm, bar, r.OpsPerSecond)
	}

	fmt.Println()
	fmt.Println("Latency Comparison (P99):")
	fmt.Println(repeatStr("-", 60))

	// Find max P99 for scaling
	var maxP99 time.Duration
	for _, r := range results {
		if r.P99 > maxP99 {
			maxP99 = r.P99
		}
	}

	for _, r := range results {
		var barLen int
		if maxP99 > 0 {
			barLen = int(float64(r.P99) / float64(maxP99) * float64(barWidth))
		}
		bar := repeatStr("=", barLen)
		fmt.Printf("%-20s |%s| %s\n", r.Algorithm, bar, r.P99.Round(time.Microsecond))
	}

	fmt.Println()
}

func repeatStr(s string, n int) string {
	result := ""
	for i := 0; i < n; i++ {
		result += s
	}
	return result
}

// SaveResults saves the benchmark results to a file
func SaveResults(results []benchmarkResult, filename string) error {
	f, err := os.Create(filename)
	if err != nil {
		return err
	}
	defer f.Close()

	fmt.Fprintf(f, "Algorithm,OpsPerSecond,Allowed,Rejected,AvgLatency,P50,P90,P95,P99\n")
	for _, r := range results {
		fmt.Fprintf(f, "%s,%.2f,%d,%d,%d,%d,%d,%d,%d\n",
			r.Algorithm,
			r.OpsPerSecond,
			r.AllowedRequests,
			r.RejectedRequests,
			r.AvgLatency.Microseconds(),
			r.P50.Microseconds(),
			r.P90.Microseconds(),
			r.P95.Microseconds(),
			r.P99.Microseconds(),
		)
	}

	return nil
}
