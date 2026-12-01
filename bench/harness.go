// Package bench drives the system under test: it resets state, switches the
// inventory strategy, runs load, snapshots the stores and checks the result.
// The integration tests and the benchmark sweep use the same harness, so a
// benchmark number and a correctness verdict always come from the same kind
// of run.
package bench

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/beriltatli/no-oversell/checker"
	"github.com/beriltatli/no-oversell/checker/history"
	"github.com/beriltatli/no-oversell/checker/snapshot"
	"github.com/beriltatli/no-oversell/inventory"
	"github.com/beriltatli/no-oversell/loadgen"
)

type Harness struct {
	Root       string
	PGURL      string
	RedisAddr  string
	ServiceURL string
	Brokers    string
	pg         *pgx.Conn
	rdb        *redis.Client
	admin      *kadm.Client
	// provenance replaces gatherProvenance in tests.
	provenance func() (Provenance, error)
}

func New(ctx context.Context) (*Harness, error) {
	root, err := repoRoot()
	if err != nil {
		return nil, err
	}
	h := &Harness{
		Root:       root,
		PGURL:      envOr("NO_OVERSELL_PG", "postgres://shop:shop@127.0.0.1:55432/shop?sslmode=disable"),
		RedisAddr:  envOr("NO_OVERSELL_REDIS", "127.0.0.1:56379"),
		ServiceURL: envOr("NO_OVERSELL_INVENTORY", "http://127.0.0.1:8081"),
		Brokers:    envOr("NO_OVERSELL_BROKERS", "127.0.0.1:19092"),
	}
	if h.pg, err = pgx.Connect(ctx, h.PGURL); err != nil {
		return nil, fmt.Errorf("connect postgres (is the stack up? make up): %w", err)
	}
	h.rdb = redis.NewClient(&redis.Options{Addr: h.RedisAddr})
	cl, err := kgo.NewClient(kgo.SeedBrokers(h.Brokers))
	if err != nil {
		return nil, err
	}
	h.admin = kadm.NewClient(cl)
	return h, h.rdb.Ping(ctx).Err()
}

func (h *Harness) Close() {
	h.pg.Close(context.Background())
	h.rdb.Close()
	h.admin.Close()
}

// Stock is the starting inventory of a run: one SKU, optionally sharded.
type Stock struct {
	SKU        string
	Initial    int
	PriceCents int64
	Buckets    int
}

// Reset empties every store and loads stock into all of them, so whichever
// strategy runs next starts from the same state.
func (h *Harness) Reset(ctx context.Context, s Stock) error {
	if s.Buckets < 1 {
		s.Buckets = 1
	}
	tx, err := h.pg.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	batch := &pgx.Batch{}
	// Held until both stores are reset: a reconciler pass that read the
	// previous run's claims cannot write them into this one.
	batch.Queue(`SELECT pg_advisory_xact_lock($1)`, inventory.ReconcileLock)
	batch.Queue(`TRUNCATE orders, reservations, outbox, processed_messages, stock_bucket, stock`)
	batch.Queue(`INSERT INTO stock (sku, initial, available, price_cents) VALUES ($1, $2, $2, $3)`, s.SKU, s.Initial, s.PriceCents)
	for b := range s.Buckets {
		// Spread the remainder over the first buckets: 500 over 8 is 63,63,63,63,62,62,62,62.
		n := s.Initial / s.Buckets
		if b < s.Initial%s.Buckets {
			n++
		}
		batch.Queue(`INSERT INTO stock_bucket (sku, bucket, initial, available) VALUES ($1, $2, $3, $3)`, s.SKU, b, n)
	}
	if err := tx.SendBatch(ctx, batch).Close(); err != nil {
		return fmt.Errorf("reset postgres: %w", err)
	}
	if err := h.rdb.FlushDB(ctx).Err(); err != nil {
		return fmt.Errorf("reset redis: %w", err)
	}
	if err := h.rdb.HSet(ctx, inventory.StockKey(s.SKU), "available", s.Initial, "version", 0).Err(); err != nil {
		return fmt.Errorf("reset redis: %w", err)
	}
	return tx.Commit(ctx)
}

// UseStrategy restarts the inventory service with the named strategy and
// waits until it reports that strategy back. Compose leaves the container
// running when nothing about it changed.
func (h *Harness) UseStrategy(ctx context.Context, strategy string, env ...string) error {
	return h.upInventory(ctx, false, strategy, env...)
}

// RecreateInventory is UseStrategy that always starts a new process, for
// measurements that must each begin from the same cold state.
func (h *Harness) RecreateInventory(ctx context.Context, strategy string, env ...string) error {
	return h.upInventory(ctx, true, strategy, env...)
}

func (h *Harness) upInventory(ctx context.Context, recreate bool, strategy string, env ...string) error {
	if strategy == RedisReconciled {
		strategy, env = "redis", append(env, "RECONCILE_INTERVAL="+reconcileInterval.String())
	}
	args := []string{"compose", "-f", filepath.Join(h.Root, "deploy", "docker-compose.yml"), "up", "-d", "--wait"}
	if recreate {
		args = append(args, "--force-recreate")
	}
	cmd := exec.CommandContext(ctx, "docker", append(args, "inventory")...)
	cmd.Env = append(append(os.Environ(), "STRATEGY="+strategy), env...)
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("restart inventory: %v\n%s", err, out)
	}
	stats, err := h.stats(ctx)
	if err != nil {
		return err
	}
	if stats.Strategy != strategy {
		return fmt.Errorf("inventory runs %q, want %q", stats.Strategy, strategy)
	}
	return nil
}

type serviceStats struct {
	Strategy  string                    `json:"strategy"`
	Counters  inventory.CounterSnapshot `json:"counters"`
	Pool      PoolStats                 `json:"pool"`
	Decisions DecisionLogStats          `json:"decisions"`
}

// DecisionLogStats is inventory's decision log producer since the process
// started: records still buffered, acknowledged and lost, and the produce
// batches (flushes) written with their uncompressed bytes.
type DecisionLogStats struct {
	Mode     string `json:"mode"`
	Buffered int64  `json:"buffered"`
	Logged   int64  `json:"logged"`
	Failed   int64  `json:"failed"`
	Batches  int64  `json:"batches"`
	Bytes    int64  `json:"bytes"`
}

func (s DecisionLogStats) Sub(before DecisionLogStats) DecisionLogStats {
	return DecisionLogStats{
		Mode: s.Mode, Buffered: s.Buffered,
		Logged: s.Logged - before.Logged, Failed: s.Failed - before.Failed,
		Batches: s.Batches - before.Batches, Bytes: s.Bytes - before.Bytes,
	}
}

// PoolStats is the inventory service's connection pool: how often a claim
// had to wait for a connection, and for how long in total.
type PoolStats struct {
	Acquires       int64 `json:"acquires"`
	AcquireNanos   int64 `json:"acquire_ns"`
	WaitedAcquires int64 `json:"waited_acquires"`
	Canceled       int64 `json:"canceled"`
}

func (s PoolStats) Sub(before PoolStats) PoolStats {
	return PoolStats{
		Acquires:       s.Acquires - before.Acquires,
		AcquireNanos:   s.AcquireNanos - before.AcquireNanos,
		WaitedAcquires: s.WaitedAcquires - before.WaitedAcquires,
		Canceled:       s.Canceled - before.Canceled,
	}
}

func (h *Harness) stats(ctx context.Context) (serviceStats, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, h.ServiceURL+"/stats", nil)
	if err != nil {
		return serviceStats{}, err
	}
	// A fresh connection: one kept from before a run has outlived the
	// server's idle timeout by the time the run ends.
	resp, err := (&http.Client{Transport: &http.Transport{DisableKeepAlives: true}, Timeout: 5 * time.Second}).Do(req)
	if err != nil {
		return serviceStats{}, err
	}
	defer resp.Body.Close()
	var s serviceStats
	return s, json.NewDecoder(resp.Body).Decode(&s)
}

// Generator selects open-loop arrivals or the closed-loop control.
type Generator struct {
	ClosedUsers int // zero means open loop
}

func (g Generator) String() string {
	if g.ClosedUsers > 0 {
		return fmt.Sprintf("closed-loop(%d users)", g.ClosedUsers)
	}
	return "open-loop"
}

// Run is one reset-free load → snapshot → check cycle.
type Run struct {
	Strategy  string             `json:"strategy"`
	Generator string             `json:"generator"`
	Load      loadgen.Config     `json:"load"`
	Summary   loadgen.Summary    `json:"summary"`
	Ops       checker.OpCounts   `json:"ops"`
	Verdict   map[string]Verdict `json:"verdict"`
	// Liveness is reported beside the safety verdict, never inside it.
	Liveness map[string]Verdict        `json:"liveness"`
	Answers  *checker.Answers          `json:"answers"`
	Counters inventory.CounterSnapshot `json:"counters"`
	Pool     PoolStats                 `json:"pool"`
	// DecisionLog is the decision log's producer over the run.
	DecisionLog DecisionLogStats   `json:"decision_log"`
	History     []history.Op       `json:"-"`
	Decisions   []checker.Decision `json:"-"`
	Report      checker.Report     `json:"-"`
	State       checker.State      `json:"-"`
}

// Verdict is the compact per-invariant outcome kept in results/; the full
// report with every offending key stays beside the history in results/runs/.
type Verdict struct {
	Status     checker.Status `json:"status"`
	Violations int            `json:"violations"`
}

// Execute runs load against whatever strategy the service runs now, then
// checks the outcome. during, if not nil, runs concurrently with the load
// (fault injection). The history and full report go to results/runs/<dir>.
func (h *Harness) Execute(ctx context.Context, strategy string, cfg loadgen.Config, gen Generator,
	during func(context.Context) error, dir string) (Run, error) {
	r := Run{Strategy: strategy, Generator: gen.String(), Load: cfg}
	runDir := filepath.Join(h.Root, "results", "runs", dir)
	if err := os.MkdirAll(runDir, 0o755); err != nil {
		return r, err
	}
	if err := h.Settle(ctx); err != nil {
		return r, err
	}
	before, err := h.stats(ctx)
	if err != nil {
		return r, err
	}
	mark, err := h.markDecisions(ctx)
	if err != nil {
		return r, err
	}
	if r.Summary, r.History, err = record(ctx, cfg, gen, during, runDir); err != nil {
		return r, err
	}
	// A request the client gave up on can still be running in the service and
	// commit after this point; counters and the snapshot wait for it.
	if err := h.Settle(ctx); err != nil {
		return r, err
	}
	if strategy == RedisReconciled {
		if err := h.awaitReconciled(ctx, cfg.SKU); err != nil {
			return r, err
		}
	}
	after, err := h.stats(ctx)
	if err != nil {
		return r, err
	}
	r.Counters = after.Counters.Sub(before.Counters)
	r.Pool = after.Pool.Sub(before.Pool)
	r.DecisionLog = after.Decisions.Sub(before.Decisions)

	r.State, err = snapshot.Read(ctx, h.pg, h.rdb, snapshot.Options{TTLElapsed: true, StockIn: StockSourceFor(strategy)})
	if err != nil {
		return r, err
	}
	if r.Decisions, err = h.decisionsSince(ctx, mark, runDir); err != nil {
		return r, err
	}
	r.Report, r.Ops, r.Verdict, r.Liveness = verdicts(r.History, r.State, r.Decisions)
	r.Answers = r.Report.Answers
	return r, writeReport(runDir, r.Report)
}

// record runs the load, writing the history to runDir as it goes, and
// returns it paired into operations. during, if not nil, runs concurrently
// with the load.
func record(ctx context.Context, cfg loadgen.Config, gen Generator, during func(context.Context) error,
	runDir string) (loadgen.Summary, []history.Op, error) {
	var sum loadgen.Summary
	f, err := os.Create(filepath.Join(runDir, "history.jsonl"))
	if err != nil {
		return sum, nil, err
	}
	defer f.Close()
	rec := history.NewRecorder(f, time.Now())
	duringErr := make(chan error, 1)
	if during != nil {
		go func() { duringErr <- during(ctx) }()
	} else {
		duringErr <- nil
	}
	if gen.ClosedUsers > 0 {
		sum, err = loadgen.RunClosed(ctx, cfg, gen.ClosedUsers, rec)
	} else {
		sum, err = loadgen.Run(ctx, cfg, rec)
	}
	if err := errors.Join(err, <-duringErr); err != nil {
		return sum, nil, err
	}
	if _, err := f.Seek(0, 0); err != nil {
		return sum, nil, err
	}
	events, err := history.Read(f)
	if err != nil {
		return sum, nil, err
	}
	ops, err := history.Pair(events)
	return sum, ops, err
}

// verdicts runs the safety invariants and, with the run's decision log,
// the liveness checks at their default bounds.
func verdicts(ops []history.Op, s checker.State, decisions []checker.Decision) (
	checker.Report, checker.OpCounts, map[string]Verdict, map[string]Verdict) {
	rep := checker.Check(ops, s)
	checker.CheckLiveness(&rep, ops, s, decisions, checker.DefaultLiveness)
	return rep, rep.Ops, compact(rep.Results), compact(rep.Liveness)
}

func writeReport(runDir string, rep checker.Report) error {
	full, err := json.MarshalIndent(rep, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(runDir, "report.json"), full, 0o644)
}

// Settle waits until the previous run has drained: no query from the
// inventory service's request pool is still executing in Postgres (its
// background loops have pools of their own and are not waited for), and
// the service answers 20 consecutive probes on
// fresh connections. Without it, a run that follows an overloaded one
// inherits its backlog, and after a restart, connections can still be
// routed to the old container for a few seconds.
func (h *Harness) Settle(ctx context.Context) error {
	client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}, Timeout: time.Second}
	deadline := time.Now().Add(time.Minute)
	for streak := 0; streak < 20; {
		if time.Now().After(deadline) {
			return errors.New("system did not settle within a minute")
		}
		var active int
		if err := h.pg.QueryRow(ctx, `
			SELECT count(*) FROM pg_stat_activity
			WHERE application_name = 'inventory' AND state <> 'idle'`).Scan(&active); err != nil {
			return err
		}
		probe := false
		if resp, err := client.Get(h.ServiceURL + "/stats"); err == nil {
			probe = resp.StatusCode == http.StatusOK
			resp.Body.Close()
		}
		if active == 0 && probe {
			streak++
		} else {
			streak = 0
		}
		time.Sleep(50 * time.Millisecond)
	}
	return nil
}

// Transport runs load against the echo endpoint, which touches no store,
// and returns its history: the apparatus measured on its own.
func (h *Harness) Transport(ctx context.Context, cfg loadgen.Config, dir string) (loadgen.Summary, []history.Op, error) {
	if err := h.Settle(ctx); err != nil {
		return loadgen.Summary{}, nil, err
	}
	cfg.Path = "/echo"
	runDir := filepath.Join(h.Root, "results", "runs", dir)
	if err := os.MkdirAll(runDir, 0o755); err != nil {
		return loadgen.Summary{}, nil, err
	}
	f, err := os.Create(filepath.Join(runDir, "history.jsonl"))
	if err != nil {
		return loadgen.Summary{}, nil, err
	}
	defer f.Close()
	sum, err := loadgen.Run(ctx, cfg, history.NewRecorder(f, time.Now()))
	if err != nil {
		return sum, nil, err
	}
	if _, err := f.Seek(0, 0); err != nil {
		return sum, nil, err
	}
	events, err := history.Read(f)
	if err != nil {
		return sum, nil, err
	}
	ops, err := history.Pair(events)
	return sum, ops, err
}

// RedisReconciled is the redis strategy with its reconciler on, the way it
// would ship: the dual write between the Redis claim and the Postgres order
// is closed by rolling orphaned claims forward (services/inventory/reconcile.go).
// Plain "redis" leaves it open, as the control that shows the violation.
const RedisReconciled = "redis-reconciled"

const reconcileInterval = 200 * time.Millisecond

// awaitReconciled waits until every claim Redis made for sku has an order,
// or until the reconciler had ample time to write them. A claim still
// without one after that is left for the checker to find.
func (h *Harness) awaitReconciled(ctx context.Context, sku string) error {
	deadline := time.Now().Add(50 * reconcileInterval)
	for time.Now().Before(deadline) {
		claims, err := h.rdb.HLen(ctx, inventory.ClaimsKey(sku)).Result()
		if err != nil {
			return err
		}
		var orders int64
		if err := h.pg.QueryRow(ctx, `SELECT count(*) FROM orders WHERE sku = $1`, sku).Scan(&orders); err != nil {
			return err
		}
		if orders >= claims {
			return nil
		}
		select {
		case <-time.After(reconcileInterval / 4):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

// StockSourceFor tells the snapshot where a strategy keeps its counts.
func StockSourceFor(strategy string) snapshot.StockSource {
	switch strategy {
	case "redis", RedisReconciled:
		return snapshot.StockInRedis
	case "buckets", "buckets-fallback":
		return snapshot.StockInBuckets
	}
	return snapshot.StockInPostgres
}

// PausePostgres freezes the database container for d, starting after
// delay: a stall the clients cannot distinguish from a slow server.
func (h *Harness) PausePostgres(delay, d time.Duration) func(context.Context) error {
	return func(ctx context.Context) error {
		select {
		case <-time.After(delay):
		case <-ctx.Done():
			return ctx.Err()
		}
		if out, err := exec.CommandContext(ctx, "docker", "pause", "no-oversell-postgres-1").CombinedOutput(); err != nil {
			return fmt.Errorf("pause: %v: %s", err, out)
		}
		time.Sleep(d)
		if out, err := exec.Command("docker", "unpause", "no-oversell-postgres-1").CombinedOutput(); err != nil {
			return fmt.Errorf("unpause: %v: %s", err, out)
		}
		return nil
	}
}

// Environment is the hardware and the limits every number was measured
// under, read from the running system rather than typed in.
type Environment struct {
	Host       string            `json:"host"`
	DockerVM   string            `json:"docker_vm"`
	Containers map[string]string `json:"containers"`
	PoolSize   string            `json:"inventory_pool_max_conns"`
	Generator  string            `json:"generator"`
}

func (h *Harness) Environment(ctx context.Context) (Environment, error) {
	env := Environment{Containers: map[string]string{}, Generator: "on the host, outside Docker, same machine"}
	cpu, err := output(ctx, "sysctl", "-n", "machdep.cpu.brand_string")
	if err != nil {
		return env, err
	}
	mem, err := output(ctx, "sysctl", "-n", "hw.memsize")
	if err != nil {
		return env, err
	}
	env.Host = cpu + ", " + mem + " bytes"
	if env.DockerVM, err = output(ctx, "docker", "info", "--format", "{{.NCPU}} cpus, {{.MemTotal}} bytes"); err != nil {
		return env, err
	}
	for _, c := range []string{"postgres", "redis", "inventory"} {
		if env.Containers[c], err = output(ctx, "docker", "inspect", "-f",
			"mem={{.HostConfig.Memory}} swap={{.HostConfig.MemorySwap}} nanocpus={{.HostConfig.NanoCpus}} image={{.Config.Image}}",
			"no-oversell-"+c+"-1"); err != nil {
			return env, err
		}
	}
	vars, err := output(ctx, "docker", "inspect", "-f", "{{range .Config.Env}}{{println .}}{{end}}", "no-oversell-inventory-1")
	if err != nil {
		return env, err
	}
	for _, line := range strings.Split(vars, "\n") {
		if v, ok := strings.CutPrefix(line, "POOL_MAX_CONNS="); ok {
			env.PoolSize = v
		}
	}
	return env, nil
}

// WriteResult stores v, a JSON object, as indented JSON under results/,
// with its Provenance first. It does not overwrite an earlier phase's file
// unless RewriteResults allows it.
func (h *Harness) WriteResult(name string, v any) error {
	if err := checkPhase(filepath.Join(h.Root, "results"), name, os.Getenv(RewriteResults)); err != nil {
		return err
	}
	gather := h.provenance
	if gather == nil {
		gather = h.gatherProvenance
	}
	p, err := gather()
	if err != nil {
		return fmt.Errorf("provenance for %s: %w", name, err)
	}
	b, err := withProvenance(v, p)
	if err != nil {
		return fmt.Errorf("%s: %w", name, err)
	}
	path := filepath.Join(h.Root, "results", name)
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	return os.WriteFile(path, append(b, '\n'), 0o644)
}

func output(ctx context.Context, name string, args ...string) (string, error) {
	out, err := exec.CommandContext(ctx, name, args...).Output()
	if err != nil {
		return "", fmt.Errorf("%s %v: %w", name, args, err)
	}
	return strings.TrimSpace(string(out)), nil
}

func repoRoot() (string, error) {
	dir, err := os.Getwd()
	if err != nil {
		return "", err
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir, nil
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", errors.New("go.mod not found above the working directory")
		}
		dir = parent
	}
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
