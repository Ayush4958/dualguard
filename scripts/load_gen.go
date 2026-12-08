//go:build ignore

// Command load_gen generates concurrent POST /orders load against DualGuard's
// order-service and optionally mirrors traffic to naive-service for side-by-side
// Prometheus, Grafana, and Jaeger observability demos.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/signal"
	"sort"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

type orderRequest struct {
	CustomerID string   `json:"customer_id"`
	Amount     float64  `json:"amount"`
	Items      []string `json:"items"`
}

type targetStats struct {
	name      string
	url       string
	sent      atomic.Int64
	succeeded atomic.Int64
	failed    atomic.Int64

	mu        sync.Mutex
	latencies []time.Duration
}

func (s *targetStats) recordLatency(d time.Duration) {
	s.mu.Lock()
	s.latencies = append(s.latencies, d)
	s.mu.Unlock()
}

func main() {
	var (
		url         = flag.String("url", "http://localhost:8081", "DualGuard order-service base URL")
		naiveURL    = flag.String("naive-url", "", "Optional naive-service base URL to receive mirrored load")
		rate        = flag.Int("rate", 100, "Target requests per second per enabled target (<=0 for unthrottled)")
		duration    = flag.Duration("duration", 30*time.Second, "Load generation duration")
		concurrency = flag.Int("concurrency", 16, "Concurrent worker goroutines per target")
	)
	flag.Parse()

	if *concurrency <= 0 {
		*concurrency = 1
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	runCtx, cancel := context.WithTimeout(ctx, *duration)
	defer cancel()

	client := &http.Client{
		Timeout: 10 * time.Second,
		Transport: &http.Transport{
			MaxIdleConns:        *concurrency * 4,
			MaxIdleConnsPerHost: *concurrency * 2,
			IdleConnTimeout:     30 * time.Second,
		},
	}

	targets := []*targetStats{{name: "dualguard", url: *url}}
	if *naiveURL != "" {
		targets = append(targets, &targetStats{name: "naive", url: *naiveURL})
	}

	start := time.Now()
	fmt.Printf("DualGuard load generator starting: duration=%s rate=%d rps concurrency=%d targets=%d\n",
		*duration, *rate, *concurrency, len(targets))

	var wg sync.WaitGroup
	for _, tgt := range targets {
		wg.Add(1)
		go func(t *targetStats) {
			defer wg.Done()
			runTarget(runCtx, client, t, *rate, *concurrency)
		}(tgt)
	}

	// Periodic progress line every 5s.
	progDone := make(chan struct{})
	go func() {
		defer close(progDone)
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-runCtx.Done():
				return
			case <-ticker.C:
				for _, t := range targets {
					fmt.Printf("[%4.1fs] %-9s sent=%d ok=%d fail=%d\n",
						time.Since(start).Seconds(), t.name,
						t.sent.Load(), t.succeeded.Load(), t.failed.Load())
				}
			}
		}
	}()

	wg.Wait()
	cancel()
	<-progDone

	elapsed := time.Since(start)
	fmt.Println("\n=== Load Generator Summary ===")
	for _, t := range targets {
		printSummary(t, elapsed)
	}
}

func runTarget(ctx context.Context, client *http.Client, stats *targetStats, rate int, concurrency int) {
	jobs := make(chan int64, concurrency*2)

	var workers sync.WaitGroup
	for w := 0; w < concurrency; w++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for seq := range jobs {
				reqStart := time.Now()
				// Use a dedicated per-request timeout instead of runCtx so stop-at-duration
				// drains in-flight DB transactions cleanly instead of aborting them mid-commit.
				ok := sendOrder(client, stats.url, seq)
				stats.recordLatency(time.Since(reqStart))
				stats.sent.Add(1)
				if ok {
					stats.succeeded.Add(1)
				} else {
					stats.failed.Add(1)
				}
			}
		}()
	}

	var seq int64
	if rate <= 0 {
		for ctx.Err() == nil {
			seq++
			select {
			case <-ctx.Done():
				close(jobs)
				workers.Wait()
				return
			case jobs <- seq:
			}
		}
	} else {
		interval := time.Second / time.Duration(rate)
		if interval <= 0 {
			interval = time.Nanosecond
		}
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				close(jobs)
				workers.Wait()
				return
			case <-ticker.C:
				seq++
				select {
				case jobs <- seq:
				default:
					// Drop ticket under backpressure rather than accumulating unbounded lag.
				}
			}
		}
	}

	close(jobs)
	workers.Wait()
}

func sendOrder(client *http.Client, baseURL string, seq int64) bool {
	payload, err := json.Marshal(orderRequest{
		CustomerID: fmt.Sprintf("cust-load-%d", seq%500),
		Amount:     float64(25+(seq%200)) + 0.50,
		Items:      []string{"SKU-BOOK-01", "SKU-CABLE-02"},
	})
	if err != nil {
		return false
	}

	reqCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, baseURL+"/orders", bytes.NewReader(payload))
	if err != nil {
		return false
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := client.Do(req)
	if err != nil {
		return false
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	return resp.StatusCode >= 200 && resp.StatusCode < 300
}

func printSummary(stats *targetStats, elapsed time.Duration) {
	sent := stats.sent.Load()
	ok := stats.succeeded.Load()
	fail := stats.failed.Load()
	rps := float64(sent) / elapsed.Seconds()

	stats.mu.Lock()
	lats := append([]time.Duration(nil), stats.latencies...)
	stats.mu.Unlock()
	sort.Slice(lats, func(i, j int) bool { return lats[i] < lats[j] })

	var p50, p95, p99 time.Duration
	if len(lats) > 0 {
		p50 = lats[int(float64(len(lats)-1)*0.50)]
		p95 = lats[int(float64(len(lats)-1)*0.95)]
		p99 = lats[int(float64(len(lats)-1)*0.99)]
	}

	fmt.Printf("%-9s elapsed=%.2fs sent=%d ok=%d fail=%d throughput=%.1f req/s p50=%s p95=%s p99=%s\n",
		stats.name, elapsed.Seconds(), sent, ok, fail, rps, p50, p95, p99)
}
