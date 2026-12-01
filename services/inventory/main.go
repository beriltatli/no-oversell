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
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/beriltatli/no-oversell/bus"
	"github.com/beriltatli/no-oversell/crashpoint"
	"github.com/beriltatli/no-oversell/inventory"
	"github.com/beriltatli/no-oversell/outbox"
	"github.com/beriltatli/no-oversell/saga"
)

type config struct {
	listenAddr   string
	databaseURL  string
	poolMaxConns int32
	strategy     string
	redisAddr    string
	// Saga mode runs only when brokers are configured.
	brokers        []string
	reservationTTL time.Duration
	crash          string
	duplicate      bool
	// reconcileInterval, when set with the redis strategy, rolls orphaned
	// Redis claims forward into orders. It serves the direct /buy path
	// only: in saga mode a claim is recorded as a reservation, and the bus
	// redelivers the command until that write lands. Unset, the dual write
	// is left open, as the test that shows its violation needs it.
	reconcileInterval time.Duration
	decisionLog       logMode
}

func loadConfig() (config, error) {
	c := config{
		listenAddr:  envOr("LISTEN_ADDR", ":8080"),
		databaseURL: os.Getenv("DATABASE_URL"),
		strategy:    envOr("STRATEGY", "naive"),
		redisAddr:   os.Getenv("REDIS_ADDR"),
		crash:       os.Getenv("CRASH_AFTER_COMMIT"),
		duplicate:   os.Getenv("DUPLICATE_PUBLISH") == "1",
	}
	if b := os.Getenv("BROKERS"); b != "" {
		c.brokers = strings.Split(b, ",")
	}
	ttl, err := time.ParseDuration(envOr("RESERVATION_TTL", "2s"))
	if err != nil {
		return c, fmt.Errorf("RESERVATION_TTL: %w", err)
	}
	c.reservationTTL = ttl
	if v := os.Getenv("RECONCILE_INTERVAL"); v != "" {
		if c.reconcileInterval, err = time.ParseDuration(v); err != nil {
			return c, fmt.Errorf("RECONCILE_INTERVAL: %w", err)
		}
	}
	if c.decisionLog, err = parseLogMode(envOr("DECISION_LOG", string(logSync))); err != nil {
		return c, err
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
	// The harness waits for this pool's queries, and only this pool's, to
	// drain before it reads the final state.
	poolCfg.ConnConfig.RuntimeParams["application_name"] = "inventory"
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
	if len(cfg.brokers) > 0 && cfg.decisionLog != logOff {
		l := &decisionLog{mode: cfg.decisionLog}
		// Under async the buffer holds twice a burst's answers, so a slow
		// broker drops records only past that; the default would drop
		// them at a fifth of a burst.
		cl, err := kgo.NewClient(kgo.SeedBrokers(cfg.brokers...), kgo.MaxBufferedRecords(100_000), kgo.WithHooks(l))
		if err != nil {
			return err
		}
		l.client = cl
		defer cl.Close()
		// Runs before Close: a restart between runs sends what is buffered.
		defer func() {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			cl.Flush(ctx)
		}()
		if err := bus.EnsureTopics(ctx, cl, 8, decisionsTopic); err != nil {
			return err
		}
		srv.decisions = l
	}
	var reservations *saga.Reservations
	var relay *outbox.Relay
	errc := make(chan error, 8)
	if store, ok := strategy.(*inventory.RedisLua); ok && cfg.reconcileInterval > 0 {
		reconcilePool, err := backgroundPool(ctx, cfg.databaseURL, "inventory-reconcile", 2)
		if err != nil {
			return err
		}
		defer reconcilePool.Close()
		go func() {
			errc <- fmt.Errorf("reconcile: %w", reconcile(ctx, reconcilePool, store, cfg.reconcileInterval))
		}()
	}
	if len(cfg.brokers) > 0 {
		if reservations, relay, err = startSaga(ctx, cfg, strategy, srv.decisions, errc); err != nil {
			return err
		}
	}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /buy", srv.buy)
	mux.HandleFunc("POST /gate", srv.gate)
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
		stats := map[string]any{
			"strategy": strategy.Name(),
			"counters": counters.Snapshot(),
			"pool": map[string]int64{
				"acquires":        p.AcquireCount(),
				"acquire_ns":      int64(p.AcquireDuration()),
				"waited_acquires": p.EmptyAcquireCount(),
				"canceled":        p.CanceledAcquireCount(),
			},
		}
		stats["decisions"] = srv.decisions.stats()
		if reservations != nil {
			stats["saga"] = map[string]int64{
				"duplicates_absorbed":  reservations.Duplicates.Load(),
				"expired":              reservations.Expired.Load(),
				"published":            relay.Published.Load(),
				"published_duplicates": relay.Duplicated.Load(),
			}
		}
		json.NewEncoder(w).Encode(stats)
	})
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		if err := pool.Ping(r.Context()); err != nil {
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
		}
	})
	httpServer := &http.Server{Addr: cfg.listenAddr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}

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

// startSaga runs the relay, the command consumer and the expiry loop. They
// get a pool of their own, so they take no connections from the claims
// measured in phase 2.
func startSaga(ctx context.Context, cfg config, strategy inventory.Strategy, decisions *decisionLog,
	errc chan<- error) (*saga.Reservations, *outbox.Relay, error) {
	crash, err := crashpoint.Parse(cfg.crash)
	if err != nil {
		return nil, nil, err
	}
	// One connection per partition handled at once, a few for the relay
	// and the expiry loop.
	sagaPool, err := backgroundPool(ctx, cfg.databaseURL, "inventory-saga", 16)
	if err != nil {
		return nil, nil, err
	}
	producer, err := kgo.NewClient(kgo.SeedBrokers(cfg.brokers...), kgo.ProducerLinger(0))
	if err != nil {
		return nil, nil, err
	}
	if err := bus.EnsureTopics(ctx, producer, 8, saga.InventoryCommands, saga.InventoryEvents); err != nil {
		return nil, nil, err
	}
	consumer, err := kgo.NewClient(append(bus.ConsumerOptions("inventory", "inventory-0", saga.InventoryCommands),
		kgo.SeedBrokers(cfg.brokers...))...)
	if err != nil {
		return nil, nil, err
	}
	reservations := &saga.Reservations{Pool: sagaPool, Strategy: strategy, TTL: cfg.reservationTTL, Crash: crash,
		LogSoldOut: decisions.soldOut}
	relay := &outbox.Relay{Pool: sagaPool, Client: producer, Source: "inventory", Duplicate: cfg.duplicate, Crash: crash}
	go func() { errc <- fmt.Errorf("relay: %w", relay.Run(ctx)) }()
	go func() { errc <- fmt.Errorf("consumer: %w", bus.Consume(ctx, consumer, reservations.Handle)) }()
	go func() { errc <- fmt.Errorf("expiry: %w", reservations.RunExpiry(ctx, 100*time.Millisecond)) }()
	slog.Info("saga mode", "ttl", cfg.reservationTTL, "duplicate_publish", cfg.duplicate, "crash", cfg.crash)
	return reservations, relay, nil
}

// backgroundPool is a pool for work that serves no request. Its name keeps
// it out of the harness's wait for in-flight requests to drain.
func backgroundPool(ctx context.Context, databaseURL, name string, size int32) (*pgxpool.Pool, error) {
	poolCfg, err := pgxpool.ParseConfig(databaseURL)
	if err != nil {
		return nil, err
	}
	poolCfg.MaxConns = size
	poolCfg.ConnConfig.RuntimeParams["application_name"] = name
	return pgxpool.NewWithConfig(ctx, poolCfg)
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
	case "buckets-fallback":
		return inventory.NewBucketsWithFallback(pool, counters), nil
	case "redis":
		if cfg.redisAddr == "" {
			return nil, errors.New("strategy redis needs REDIS_ADDR")
		}
		return inventory.NewRedisLua(pool, redis.NewClient(&redis.Options{Addr: cfg.redisAddr, PoolSize: int(cfg.poolMaxConns)}), counters), nil
	}
	return nil, fmt.Errorf("unknown strategy %q", cfg.strategy)
}

type server struct {
	strategy  inventory.Strategy
	pool      *pgxpool.Pool
	decisions *decisionLog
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
	// Every answer has a record, not only "sold out": the count of records
	// against the count of answers is how a lost record shows.
	var code int
	var body buyResponse
	switch {
	case err == nil:
		code, body = http.StatusOK, buyResponse{Status: "confirmed", StockVersion: claim.StockVersion}
	case errors.Is(err, inventory.ErrSoldOut):
		code, body = http.StatusConflict, buyResponse{Status: "sold_out"}
	case errors.Is(err, inventory.ErrContention):
		code, body = http.StatusTooManyRequests, buyResponse{Status: "contention"}
	case errors.Is(err, inventory.ErrUnknownSKU):
		code, body = http.StatusNotFound, buyResponse{Status: "rejected", Error: "unknown sku"}
	case isUniqueViolation(err):
		// A retry of a key already processed. Its transaction rolled back,
		// so the unit it just claimed went back; answer with the original.
		code, body = s.replayOrder(r, req.IdempotencyKey)
	default:
		// The commit may or may not have happened. Saying "failed" here
		// would be a guess, so the client gets a status it must treat as
		// unknown.
		slog.Warn("buy outcome unknown", "key", req.IdempotencyKey, "err", err)
		code, body = http.StatusServiceUnavailable, buyResponse{Status: "unknown", Error: err.Error()}
	}
	if err := s.decisions.record(r.Context(), req.IdempotencyKey, req.SKU, body.Status, err); err != nil {
		// Under sync, an answer without its record is not given: the client
		// is told the outcome is unknown, which the checker resolves from
		// the final state.
		slog.Warn("decision not logged", "key", req.IdempotencyKey, "err", err)
		code, body = http.StatusServiceUnavailable, buyResponse{Status: "unknown", Error: "decision not logged"}
	}
	reply(w, code, body)
}

// gate tells the gateway whether a purchase is worth starting, so a crowd
// past the last unit does not cost an order row and two bus messages per
// buyer. It answers 409 only on a read that saw an empty shelf and a decision
// logged for it. Everything else is 200: an error here must not turn a buyer
// away, and the saga decides for itself.
func (s *server) gate(w http.ResponseWriter, r *http.Request) {
	var req buyRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.SKU == "" || req.IdempotencyKey == "" {
		reply(w, http.StatusBadRequest, buyResponse{Status: "rejected", Error: "sku and idempotency_key are required"})
		return
	}
	remaining, err := s.strategy.Available(r.Context(), req.SKU)
	if err != nil || remaining > 0 {
		reply(w, http.StatusOK, buyResponse{Status: "open"})
		return
	}
	if err := s.decisions.soldOut(r.Context(), req.IdempotencyKey, req.SKU, &inventory.SoldOut{Remaining: remaining}); err != nil {
		slog.Warn("gate decision not logged", "key", req.IdempotencyKey, "err", err)
		reply(w, http.StatusOK, buyResponse{Status: "open"})
		return
	}
	reply(w, http.StatusConflict, buyResponse{Status: "sold_out"})
}

func recordOrder(idempotencyKey string) inventory.RecordFunc {
	return func(ctx context.Context, tx pgx.Tx, c inventory.Claim) error {
		_, err := tx.Exec(ctx,
			`INSERT INTO orders (idempotency_key, sku, status, bucket, stock_version) VALUES ($1, $2, 'confirmed', $3, $4)`,
			idempotencyKey, c.SKU, c.Bucket, c.StockVersion)
		return err
	}
}

func (s *server) replayOrder(r *http.Request, idempotencyKey string) (int, buyResponse) {
	var status string
	var version int64
	err := s.pool.QueryRow(r.Context(),
		`SELECT status, stock_version FROM orders WHERE idempotency_key = $1`, idempotencyKey).Scan(&status, &version)
	if err != nil || status != "confirmed" {
		return http.StatusServiceUnavailable, buyResponse{Status: "unknown", Error: "replay lookup failed"}
	}
	return http.StatusOK, buyResponse{Status: "confirmed", StockVersion: version}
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
