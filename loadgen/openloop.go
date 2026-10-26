// Package loadgen drives purchases at a fixed arrival rate and records every
// operation into a history.
package loadgen

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/beriltatli/no-oversell/checker/history"
)

type Config struct {
	URL   string // base URL of the service, e.g. http://127.0.0.1:8081
	SKU   string
	Rate  float64 // arrivals per second
	Count int
	// Timeout bounds each request from the moment it is sent. Expiry is
	// recorded as unknown, never as failure.
	Timeout   time.Duration
	MaxConns  int
	KeyPrefix string
}

type Summary struct {
	Count    int           `json:"count"`
	Rate     float64       `json:"rate"`
	Wall     time.Duration `json:"wall_ns"`
	OK       int64         `json:"ok"`
	Fail     int64         `json:"fail"`
	Unknown  int64         `json:"unknown"`
	// GeneratorCores is CPU time consumed by this process divided by wall
	// time. Near the machine's core count, the numbers describe the
	// generator rather than the system under test.
	GeneratorCores float64 `json:"generator_cores"`
	// SendLag is how late requests left relative to their intended time.
	SendLagP99 time.Duration `json:"send_lag_p99_ns"`
	SendLagMax time.Duration `json:"send_lag_max_ns"`
}

// Run sends cfg.Count purchases, the i-th at start + i/Rate, without waiting
// for earlier replies. A closed-loop generator would stop sending while the
// system is slow and so never measure the slowness (coordinated omission);
// here a slow system only makes requests overlap more.
func Run(ctx context.Context, cfg Config, rec *history.Recorder) (Summary, error) {
	if cfg.Rate <= 0 || cfg.Count <= 0 {
		return Summary{}, errors.New("rate and count must be positive")
	}
	client := &http.Client{Transport: &http.Transport{
		MaxConnsPerHost:     cfg.MaxConns,
		MaxIdleConnsPerHost: cfg.MaxConns,
		IdleConnTimeout:     90 * time.Second,
	}}
	defer client.CloseIdleConnections()

	start := rec.Start()
	cpuBefore := cpuTime()
	lags := make([]time.Duration, cfg.Count)
	var ok, fail, unknown atomic.Int64
	var recErr error
	var recErrOnce sync.Once
	var wg sync.WaitGroup

	for i := range cfg.Count {
		intended := start.Add(time.Duration(float64(i) * float64(time.Second) / cfg.Rate))
		if d := time.Until(intended); d > 0 {
			select {
			case <-time.After(d):
			case <-ctx.Done():
				wg.Wait()
				return Summary{}, ctx.Err()
			}
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			key := fmt.Sprintf("%s%06d", cfg.KeyPrefix, i)
			result, lag, err := buy(ctx, client, cfg, rec, key, intended)
			if err != nil {
				recErrOnce.Do(func() { recErr = err })
			}
			lags[i] = lag
			switch result {
			case history.OK:
				ok.Add(1)
			case history.Fail:
				fail.Add(1)
			default:
				unknown.Add(1)
			}
		}()
	}
	wg.Wait()
	wall := time.Since(start)
	if err := rec.Flush(); err != nil {
		return Summary{}, err
	}
	slices.Sort(lags)
	return Summary{
		Count:          cfg.Count,
		Rate:           cfg.Rate,
		Wall:           wall,
		OK:             ok.Load(),
		Fail:           fail.Load(),
		Unknown:        unknown.Load(),
		GeneratorCores: (cpuTime() - cpuBefore).Seconds() / wall.Seconds(),
		SendLagP99:     lags[len(lags)*99/100],
		SendLagMax:     lags[len(lags)-1],
	}, recErr
}

func buy(ctx context.Context, client *http.Client, cfg Config, rec *history.Recorder, key string, intended time.Time) (history.Type, time.Duration, error) {
	ctx, cancel := context.WithTimeout(ctx, cfg.Timeout)
	defer cancel()
	// The key travels in the body, not in an Idempotency-Key header: Go's
	// transport treats requests carrying that header as replayable and
	// resends them on its own, and those hidden retries would not appear in
	// the history.
	body := fmt.Sprintf(`{"sku":%q,"idempotency_key":%q}`, cfg.SKU, key)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, cfg.URL+"/buy", strings.NewReader(body))
	if err != nil {
		return history.Unknown, 0, err
	}
	req.Header.Set("Content-Type", "application/json")

	// The invoke is on record before any byte leaves, so a generator crash
	// can never leave an order with no invoke behind it.
	sent := time.Now()
	if err := rec.Invoke(key, "buy", cfg.SKU, intended, sent); err != nil {
		return history.Unknown, sent.Sub(intended), err
	}
	resp, err := client.Do(req)
	result, msg := classify(resp, err)
	if resp != nil {
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
	}
	return result, sent.Sub(intended), rec.Complete(key, "buy", result, time.Now(), msg)
}

// classify maps a reply to what the client can honestly claim about it.
func classify(resp *http.Response, err error) (history.Type, string) {
	if err != nil {
		var opErr *net.OpError
		if errors.As(err, &opErr) && opErr.Op == "dial" {
			// No connection was established, so the request was never
			// written and cannot have taken effect.
			return history.Fail, err.Error()
		}
		return history.Unknown, err.Error()
	}
	switch resp.StatusCode {
	case http.StatusOK:
		return history.OK, ""
	case http.StatusConflict, http.StatusNotFound, http.StatusBadRequest:
		return history.Fail, resp.Status
	}
	// 5xx included: the server may have committed before it failed to
	// produce a clean answer.
	return history.Unknown, resp.Status
}

func cpuTime() time.Duration {
	var ru syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &ru); err != nil {
		return 0
	}
	return time.Duration(ru.Utime.Nano() + ru.Stime.Nano())
}
