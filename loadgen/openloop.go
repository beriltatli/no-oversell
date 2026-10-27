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
	Path      string // defaults to /buy
}

type Summary struct {
	Count   int           `json:"count"`
	Rate    float64       `json:"rate"`
	Wall    time.Duration `json:"wall_ns"`
	OK      int64         `json:"ok"`
	Fail    int64         `json:"fail"`
	Unknown int64         `json:"unknown"`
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
	client := newClient(cfg)
	defer client.CloseIdleConnections()

	start := rec.Start()
	t := newTally(cfg.Count)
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
			result, lag, err := buy(ctx, client, cfg, rec, key(cfg, i), intended)
			t.add(i, result, lag, err)
		}()
	}
	wg.Wait()
	return t.summarize(cfg, start, rec)
}

// RunClosed is the generator this repository argues against, kept to
// measure the difference. users virtual users each send, wait for the
// reply, and only then send again at their next slot of the same schedule.
// When the system stalls, the users stall with it: the requests they would
// have sent during the stall are never sent, and latency is timed from the
// actual send. A one-second stall then appears as `users` slow samples
// instead of one second's worth of arrivals (coordinated omission).
func RunClosed(ctx context.Context, cfg Config, users int, rec *history.Recorder) (Summary, error) {
	if cfg.Rate <= 0 || cfg.Count <= 0 || users <= 0 {
		return Summary{}, errors.New("rate, count and users must be positive")
	}
	client := newClient(cfg)
	defer client.CloseIdleConnections()

	start := rec.Start()
	t := newTally(cfg.Count)
	var wg sync.WaitGroup
	for u := range users {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := u; i < cfg.Count; i += users {
				slot := start.Add(time.Duration(float64(i) * float64(time.Second) / cfg.Rate))
				if d := time.Until(slot); d > 0 {
					select {
					case <-time.After(d):
					case <-ctx.Done():
						return
					}
				}
				// The schedule slot is discarded: the clock starts at send.
				result, lag, err := buy(ctx, client, cfg, rec, key(cfg, i), time.Now())
				t.add(i, result, lag, err)
			}
		}()
	}
	wg.Wait()
	return t.summarize(cfg, start, rec)
}

type tally struct {
	cpuBefore         time.Duration
	lags              []time.Duration
	ok, fail, unknown atomic.Int64
	errOnce           sync.Once
	err               error
}

func newTally(n int) *tally {
	return &tally{cpuBefore: cpuTime(), lags: make([]time.Duration, n)}
}

func (t *tally) add(i int, result history.Type, lag time.Duration, err error) {
	if err != nil {
		t.errOnce.Do(func() { t.err = err })
	}
	t.lags[i] = lag
	switch result {
	case history.OK:
		t.ok.Add(1)
	case history.Fail:
		t.fail.Add(1)
	default:
		t.unknown.Add(1)
	}
}

func (t *tally) summarize(cfg Config, start time.Time, rec *history.Recorder) (Summary, error) {
	wall := time.Since(start)
	if err := rec.Flush(); err != nil {
		return Summary{}, err
	}
	slices.Sort(t.lags)
	return Summary{
		Count:          cfg.Count,
		Rate:           cfg.Rate,
		Wall:           wall,
		OK:             t.ok.Load(),
		Fail:           t.fail.Load(),
		Unknown:        t.unknown.Load(),
		GeneratorCores: (cpuTime() - t.cpuBefore).Seconds() / wall.Seconds(),
		SendLagP99:     t.lags[len(t.lags)*99/100],
		SendLagMax:     t.lags[len(t.lags)-1],
	}, t.err
}

func newClient(cfg Config) *http.Client {
	return &http.Client{Transport: &http.Transport{
		MaxConnsPerHost:     cfg.MaxConns,
		MaxIdleConnsPerHost: cfg.MaxConns,
		IdleConnTimeout:     90 * time.Second,
	}}
}

func key(cfg Config, i int) string { return fmt.Sprintf("%s%06d", cfg.KeyPrefix, i) }

func buy(ctx context.Context, client *http.Client, cfg Config, rec *history.Recorder, key string, intended time.Time) (history.Type, time.Duration, error) {
	ctx, cancel := context.WithTimeout(ctx, cfg.Timeout)
	defer cancel()
	// The key travels in the body, not in an Idempotency-Key header: Go's
	// transport treats requests carrying that header as replayable and
	// resends them on its own, and those hidden retries would not appear in
	// the history.
	body := fmt.Sprintf(`{"sku":%q,"idempotency_key":%q}`, cfg.SKU, key)
	path := cfg.Path
	if path == "" {
		path = "/buy"
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, cfg.URL+path, strings.NewReader(body))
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
	// 429 means every attempt was rolled back and the retry budget ran out.
	// 402 is the gateway reporting a saga that ended compensated: declined,
	// or the reservation expired; it answers only from a terminal status.
	case http.StatusConflict, http.StatusNotFound, http.StatusBadRequest, http.StatusTooManyRequests,
		http.StatusPaymentRequired:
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
