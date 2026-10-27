// Command inventory serves purchases over HTTP using one inventory strategy.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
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
	"github.com/redis/go-redis/v9"

	"github.com/beriltatli/no-oversell/inventory"
)

type config struct {
	listenAddr   string
	databaseURL  string
	poolMaxConns int32
	strategy     string
	redisAddr    string
}

func loadConfig() (config, error) {
	c := config{
		listenAddr:  envOr("LISTEN_ADDR", ":8080"),
		databaseURL: os.Getenv("DATABASE_URL"),
		strategy:    envOr("STRATEGY", "naive"),
		redisAddr:   os.Getenv("REDIS_ADDR"),
	}
	if c.databaseURL == "" {
		return c, errors.New("DATABASE_URL is required")
	}
	n, err := strconv.ParseInt(envOr("POOL_MAX_CONNS", "32"), 10, 32)
	if err != nil {
		return c, fmt.Errorf("POOL_MAX_CONNS: %w", err)
	}
	c.poolMaxConns = int32(n)
	return c, nil
}

func main() {
	if len(os.Args) > 1 && os.Args[1] == "-healthcheck" {
		os.Exit(healthcheck())
	}
	if err := run(); err != nil {
		slog.Error("inventory exited", "err", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := loadConfig()
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	poolCfg, err := pgxpool.ParseConfig(cfg.databaseURL)
	if err != nil {
		return err
	}
	// A warm pool of fixed size: connection setup must not show up as
	// latency, and the pool size is a parameter reported beside every number.
	poolCfg.MaxConns, poolCfg.MinConns = cfg.poolMaxConns, cfg.poolMaxConns
	pool, err := pgxpool.NewWithConfig(ctx, poolCfg)
	if err != nil {
		return err
	}
	defer pool.Close()

	counters := &inventory.Counters{}
	strategy, err := newStrategy(cfg, pool, counters)
	if err != nil {
		return err
	}
	srv := &server{strategy: strategy, pool: pool}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /buy", srv.buy)
	// A transport-only control for benchmarks: same HTTP path, same JSON,
	// no store. Its ceiling is the ceiling of the measuring apparatus.
	mux.HandleFunc("POST /echo", func(w http.ResponseWriter, r *http.Request) {
		var req buyRequest
		json.NewDecoder(r.Body).Decode(&req)
		reply(w, http.StatusOK, buyResponse{Status: "echo"})
	})
	mux.HandleFunc("GET /stats", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		p := pool.Stat()
		json.NewEncoder(w).Encode(map[string]any{
			"strategy": strategy.Name(),
			"counters": counters.Snapshot(),
			"pool": map[string]int64{
				"acquires":        p.AcquireCount(),
				"acquire_ns":      int64(p.AcquireDuration()),
				"waited_acquires": p.EmptyAcquireCount(),
				"canceled":        p.CanceledAcquireCount(),
			},
		})
	})
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		if err := pool.Ping(r.Context()); err != nil {
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
		}
	})
	httpServer := &http.Server{Addr: cfg.listenAddr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}

	errc := make(chan error, 1)
	go func() { errc <- httpServer.ListenAndServe() }()
	slog.Info("inventory listening", "addr", cfg.listenAddr, "strategy", strategy.Name(), "pool", cfg.poolMaxConns)
	select {
	case err := <-errc:
		return err
	case <-ctx.Done():
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return httpServer.Shutdown(shutdownCtx)
}

func newStrategy(cfg config, pool *pgxpool.Pool, counters *inventory.Counters) (inventory.Strategy, error) {
	switch cfg.strategy {
	case "naive":
		return inventory.NewNaive(pool, counters), nil
	case "naive-serializable":
		return inventory.NewNaiveSerializable(pool, counters), nil
	case "pessimistic":
		return inventory.NewPessimistic(pool, counters), nil
	case "optimistic":
		return inventory.NewOptimistic(pool, counters), nil
	case "buckets":
		return inventory.NewBuckets(pool, counters), nil
	case "redis":
		if cfg.redisAddr == "" {
			return nil, errors.New("strategy redis needs REDIS_ADDR")
		}
		return inventory.NewRedisLua(pool, redis.NewClient(&redis.Options{Addr: cfg.redisAddr, PoolSize: int(cfg.poolMaxConns)}), counters), nil
	}
	return nil, fmt.Errorf("unknown strategy %q", cfg.strategy)
}

type server struct {
	strategy inventory.Strategy
	pool     *pgxpool.Pool
}

type buyRequest struct {
	SKU            string `json:"sku"`
	IdempotencyKey string `json:"idempotency_key"`
}

type buyResponse struct {
	Status       string `json:"status"`
	StockVersion int64  `json:"stock_version,omitempty"`
	Error        string `json:"error,omitempty"`
}

func (s *server) buy(w http.ResponseWriter, r *http.Request) {
	var req buyRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.SKU == "" || req.IdempotencyKey == "" {
		reply(w, http.StatusBadRequest, buyResponse{Status: "rejected", Error: "sku and idempotency_key are required"})
		return
	}
	claim, err := s.strategy.Claim(r.Context(), req.SKU, req.IdempotencyKey, recordOrder(req.IdempotencyKey))
	switch {
	case err == nil:
		reply(w, http.StatusOK, buyResponse{Status: "confirmed", StockVersion: claim.StockVersion})
	case errors.Is(err, inventory.ErrSoldOut):
		reply(w, http.StatusConflict, buyResponse{Status: "sold_out"})
	case errors.Is(err, inventory.ErrContention):
		reply(w, http.StatusTooManyRequests, buyResponse{Status: "contention"})
	case errors.Is(err, inventory.ErrUnknownSKU):
		reply(w, http.StatusNotFound, buyResponse{Status: "rejected", Error: "unknown sku"})
	case isUniqueViolation(err):
		// A retry of a key already processed. Its transaction rolled back,
		// so the unit it just claimed went back; answer with the original.
		s.replayOrder(w, r, req.IdempotencyKey)
	default:
		// The commit may or may not have happened. Saying "failed" here
		// would be a guess, so the client gets a status it must treat as
		// unknown.
		slog.Warn("buy outcome unknown", "key", req.IdempotencyKey, "err", err)
		reply(w, http.StatusServiceUnavailable, buyResponse{Status: "unknown", Error: err.Error()})
	}
}

func recordOrder(idempotencyKey string) inventory.RecordFunc {
	return func(ctx context.Context, tx pgx.Tx, c inventory.Claim) error {
		_, err := tx.Exec(ctx,
			`INSERT INTO orders (idempotency_key, sku, status, bucket, stock_version) VALUES ($1, $2, 'confirmed', $3, $4)`,
			idempotencyKey, c.SKU, c.Bucket, c.StockVersion)
		return err
	}
}

func (s *server) replayOrder(w http.ResponseWriter, r *http.Request, idempotencyKey string) {
	var status string
	var version int64
	err := s.pool.QueryRow(r.Context(),
		`SELECT status, stock_version FROM orders WHERE idempotency_key = $1`, idempotencyKey).Scan(&status, &version)
	if err != nil || status != "confirmed" {
		reply(w, http.StatusServiceUnavailable, buyResponse{Status: "unknown", Error: "replay lookup failed"})
		return
	}
	reply(w, http.StatusOK, buyResponse{Status: "confirmed", StockVersion: version})
}

func isUniqueViolation(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "23505"
}

func reply(w http.ResponseWriter, code int, body buyResponse) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(body)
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
