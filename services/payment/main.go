// Command payment is a mock payment provider with a ledger. It can be slow,
// it can decline, and it can time out ambiguously: answer so late that the
// caller has given up, having charged or not.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

type config struct {
	listenAddr  string
	databaseURL string
	latency     time.Duration
	declineRate float64
	// ambiguousRate of requests answer only after ambiguousDelay, which the
	// caller's timeout should be shorter than; of those, ambiguousCharged
	// take effect anyway.
	ambiguousRate    float64
	ambiguousCharged float64
	ambiguousDelay   time.Duration
}

func loadConfig() (config, error) {
	c := config{listenAddr: envOr("LISTEN_ADDR", ":8080"), databaseURL: os.Getenv("DATABASE_URL")}
	if c.databaseURL == "" {
		return c, errors.New("DATABASE_URL is required")
	}
	var err error
	if c.latency, err = time.ParseDuration(envOr("LATENCY", "20ms")); err != nil {
		return c, fmt.Errorf("LATENCY: %w", err)
	}
	if c.ambiguousDelay, err = time.ParseDuration(envOr("AMBIGUOUS_DELAY", "2s")); err != nil {
		return c, fmt.Errorf("AMBIGUOUS_DELAY: %w", err)
	}
	for _, f := range []struct {
		name string
		dst  *float64
		def  string
	}{
		{"DECLINE_RATE", &c.declineRate, "0"},
		{"AMBIGUOUS_RATE", &c.ambiguousRate, "0"},
		{"AMBIGUOUS_CHARGED", &c.ambiguousCharged, "0.5"},
	} {
		if *f.dst, err = strconv.ParseFloat(envOr(f.name, f.def), 64); err != nil || *f.dst < 0 || *f.dst > 1 {
			return c, fmt.Errorf("%s must be a probability", f.name)
		}
	}
	return c, nil
}

func main() {
	if len(os.Args) > 1 && os.Args[1] == "-healthcheck" {
		os.Exit(healthcheck())
	}
	if err := run(); err != nil {
		slog.Error("payment exited", "err", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := loadConfig()
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	pool, err := pgxpool.New(ctx, cfg.databaseURL)
	if err != nil {
		return err
	}
	defer pool.Close()

	p := &provider{cfg: cfg, pool: pool}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /charges", p.handle("charge"))
	mux.HandleFunc("POST /refunds", p.handle("refund"))
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		if err := pool.Ping(r.Context()); err != nil {
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
		}
	})
	srv := &http.Server{Addr: cfg.listenAddr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	errc := make(chan error, 1)
	go func() { errc <- srv.ListenAndServe() }()
	slog.Info("payment listening", "addr", cfg.listenAddr, "latency", cfg.latency,
		"decline_rate", cfg.declineRate, "ambiguous_rate", cfg.ambiguousRate)
	select {
	case err := <-errc:
		return err
	case <-ctx.Done():
	}
	shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return srv.Shutdown(shutdown)
}

type provider struct {
	cfg  config
	pool *pgxpool.Pool
}

type request struct {
	IdempotencyKey string `json:"idempotency_key"`
	AmountCents    int64  `json:"amount_cents"`
}

type response struct {
	Outcome string `json:"outcome"`
}

func (p *provider) handle(operation string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req request
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.IdempotencyKey == "" || req.AmountCents <= 0 {
			http.Error(w, "idempotency_key and a positive amount_cents are required", http.StatusBadRequest)
			return
		}
		time.Sleep(p.cfg.latency)
		// The work is done on a context the caller cannot cancel: a
		// provider does not undo a charge because the shop hung up.
		ctx := context.WithoutCancel(r.Context())
		if rand.Float64() < p.cfg.ambiguousRate {
			if _, err := p.pool.Exec(ctx, `INSERT INTO ambiguous_answers (idempotency_key, operation) VALUES ($1, $2)`,
				req.IdempotencyKey, operation); err != nil {
				slog.Warn("recording ambiguous answer failed", "err", err)
			}
			if rand.Float64() < p.cfg.ambiguousCharged {
				if _, err := p.apply(ctx, operation, req); err != nil {
					slog.Warn("ambiguous apply failed", "err", err)
				}
			}
			time.Sleep(p.cfg.ambiguousDelay)
			http.Error(w, "gateway timeout", http.StatusGatewayTimeout)
			return
		}
		outcome, err := p.apply(ctx, operation, req)
		if err != nil {
			slog.Warn("payment failed", "op", operation, "key", req.IdempotencyKey, "err", err)
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(response{Outcome: outcome})
	}
}

// apply performs operation once per key. The idempotency row and the
// ledger row commit together, and the row's primary key makes a concurrent
// second request with the same key fail instead of charging again; that
// request then reads and returns the first one's answer.
func (p *provider) apply(ctx context.Context, operation string, req request) (string, error) {
	for range 2 {
		outcome, err := p.applyOnce(ctx, operation, req)
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" {
			continue
		}
		return outcome, err
	}
	return "", errors.New("idempotency conflict did not resolve")
}

func (p *provider) applyOnce(ctx context.Context, operation string, req request) (string, error) {
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return "", err
	}
	defer tx.Rollback(ctx)
	var outcome string
	err = tx.QueryRow(ctx, `SELECT outcome FROM idempotency WHERE idempotency_key = $1 AND operation = $2`,
		req.IdempotencyKey, operation).Scan(&outcome)
	if err == nil {
		return outcome, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return "", err
	}
	outcome = "succeeded"
	switch operation {
	case "charge":
		if rand.Float64() < p.cfg.declineRate {
			outcome = "declined"
		} else if _, err := tx.Exec(ctx, `INSERT INTO charges (idempotency_key, amount_cents) VALUES ($1, $2)`,
			req.IdempotencyKey, req.AmountCents); err != nil {
			return "", err
		}
	case "refund":
		// Refund what was charged for the key, never more, and never for a
		// key that was not charged.
		var charged int64
		if err := tx.QueryRow(ctx, `SELECT coalesce(sum(amount_cents), 0) FROM charges WHERE idempotency_key = $1`,
			req.IdempotencyKey).Scan(&charged); err != nil {
			return "", err
		}
		if charged == 0 {
			outcome = "declined"
		} else if _, err := tx.Exec(ctx, `INSERT INTO refunds (idempotency_key, amount_cents) VALUES ($1, $2)`,
			req.IdempotencyKey, charged); err != nil {
			return "", err
		}
	}
	if _, err := tx.Exec(ctx, `INSERT INTO idempotency (idempotency_key, operation, outcome) VALUES ($1, $2, $3)`,
		req.IdempotencyKey, operation, outcome); err != nil {
		return "", err
	}
	return outcome, tx.Commit(ctx)
}

func healthcheck() int {
	_, port, err := net.SplitHostPort(envOr("LISTEN_ADDR", ":8080"))
	if err != nil {
		return 1
	}
	resp, err := http.Get("http://127.0.0.1:" + port + "/healthz")
	if err != nil || resp.StatusCode != http.StatusOK {
		return 1
	}
	return 0
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
