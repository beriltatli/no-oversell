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
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/beriltatli/no-oversell/checker"
	"github.com/beriltatli/no-oversell/checker/history"
	"github.com/beriltatli/no-oversell/checker/snapshot"
	"github.com/beriltatli/no-oversell/loadgen"
)

// Saga is the harness's handle on the multi-service deployment: the order
// and payment databases beside inventory's, and the broker.
type Saga struct {
	h          *Harness
	GatewayURL string
	OrderURL   string
	orders     *pgx.Conn
	payments   *pgx.Conn
	admin      *kadm.Client
}

func (h *Harness) Saga(ctx context.Context) (*Saga, error) {
	s := &Saga{
		h:          h,
		GatewayURL: envOr("NO_OVERSELL_GATEWAY", "http://127.0.0.1:8090"),
		OrderURL:   envOr("NO_OVERSELL_ORDER", "http://127.0.0.1:8082"),
	}
	var err error
	if s.orders, err = pgx.Connect(ctx, databaseURL(h.PGURL, "orders")); err != nil {
		return nil, err
	}
	if s.payments, err = pgx.Connect(ctx, databaseURL(h.PGURL, "payments")); err != nil {
		return nil, err
	}
	cl, err := kgo.NewClient(kgo.SeedBrokers(envOr("NO_OVERSELL_BROKERS", "127.0.0.1:19092")))
	if err != nil {
		return nil, err
	}
	s.admin = kadm.NewClient(cl)
	return s, nil
}

func (s *Saga) Close() {
	s.orders.Close(context.Background())
	s.payments.Close(context.Background())
	s.admin.Close()
}

func databaseURL(base, name string) string {
	i := strings.LastIndex(base, "/")
	q := strings.Index(base[i:], "?")
	if q < 0 {
		return base[:i+1] + name
	}
	return base[:i+1] + name + base[i+q:]
}

// Faults configure the saga services for a run. The zero value injects
// nothing.
type Faults struct {
	// InventoryCrash and OrderCrash are crashpoint specs: name=probability or name=#N.
	InventoryCrash string `json:"inventory_crash,omitempty"`
	OrderCrash     string `json:"order_crash,omitempty"`
	// DuplicatePublish makes both relays publish every message twice.
	DuplicatePublish     bool          `json:"duplicate_publish,omitempty"`
	PaymentDeclineRate   float64       `json:"payment_decline_rate,omitempty"`
	PaymentAmbiguousRate float64       `json:"payment_ambiguous_rate,omitempty"`
	PaymentLatency       time.Duration `json:"payment_latency_ns,omitempty"`
	ReservationTTL       time.Duration `json:"reservation_ttl_ns"`
	// Network routes every proxied link through toxiproxy, where the chaos
	// harness adds toxics during the load.
	Network bool `json:"network,omitempty"`
	// SoldOutGate is not a fault: it makes the gateway ask inventory whether
	// the shelf is empty before it starts a saga.
	SoldOutGate bool `json:"sold_out_gate,omitempty"`
}

func (f Faults) env() []string {
	ttl := f.ReservationTTL
	if ttl == 0 {
		ttl = 2 * time.Second
	}
	env := []string{
		"INVENTORY_CRASH=" + f.InventoryCrash,
		"ORDER_CRASH=" + f.OrderCrash,
		"PAYMENT_DECLINE_RATE=" + strconv.FormatFloat(f.PaymentDeclineRate, 'f', -1, 64),
		"PAYMENT_AMBIGUOUS_RATE=" + strconv.FormatFloat(f.PaymentAmbiguousRate, 'f', -1, 64),
		"RESERVATION_TTL=" + ttl.String(),
		"DUPLICATE_PUBLISH=",
	}
	if f.DuplicatePublish {
		env[len(env)-1] = "DUPLICATE_PUBLISH=1"
	}
	if f.SoldOutGate {
		env = append(env, "SOLD_OUT_GATE=1")
	} else {
		env = append(env, "SOLD_OUT_GATE=")
	}
	latency := f.PaymentLatency
	if latency == 0 {
		latency = 20 * time.Millisecond
	}
	env = append(env, "PAYMENT_LATENCY="+latency.String())
	// Empty values fall back to the direct links in docker-compose.yml.
	routes := map[string]string{
		"INVENTORY_PG_ADDR":    "toxiproxy:15432",
		"ORDER_PG_ADDR":        "toxiproxy:15433",
		"INVENTORY_REDIS_ADDR": "toxiproxy:16379",
		"PAYMENT_ADDR":         "toxiproxy:18083",
		"ORDER_ADDR":           "toxiproxy:18082",
	}
	for name, proxy := range routes {
		if !f.Network {
			proxy = ""
		}
		env = append(env, name+"="+proxy)
	}
	return env
}

var sagaServices = []string{"inventory", "order", "payment", "gateway"}

// Use (re)starts every saga service with strategy and faults. Compose
// recreates only the containers whose configuration changed.
func (s *Saga) Use(ctx context.Context, strategy string, f Faults) error {
	args := append([]string{"compose", "-f", filepath.Join(s.h.Root, "deploy", "docker-compose.yml"), "up", "-d", "--wait"}, sagaServices...)
	cmd := exec.CommandContext(ctx, "docker", args...)
	cmd.Env = append(append(os.Environ(), "STRATEGY="+strategy), f.env()...)
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("start saga services: %v\n%s", err, out)
	}
	stats, err := s.h.stats(ctx)
	if err != nil {
		return err
	}
	if stats.Strategy != strategy {
		return fmt.Errorf("inventory runs %q, want %q", stats.Strategy, strategy)
	}
	return nil
}

// Reset empties the order and payment databases and resets stock. It must
// follow a Quiesce: a command still on the bus would otherwise land on the
// fresh state and take a unit for a purchase no history contains.
func (s *Saga) Reset(ctx context.Context, stock Stock) error {
	if _, err := s.orders.Exec(ctx, `TRUNCATE orders, outbox, processed_messages`); err != nil {
		return fmt.Errorf("reset orders: %w", err)
	}
	if _, err := s.payments.Exec(ctx, `TRUNCATE charges, refunds, idempotency`); err != nil {
		return fmt.Errorf("reset payments: %w", err)
	}
	return s.h.Reset(ctx, stock)
}

// errNotQuiet is a Quiesce that ran out of time. After a run it is not a
// harness failure: whatever is still unfinished is what the checker reports.
var errNotQuiet = errors.New("saga did not quiesce")

// Quiesce waits until nothing is left to happen on its own: both outboxes
// published, both consumer groups caught up, no reservation inside its TTL,
// no order with a payment call due or a reply outstanding, and no order
// status changing for quietFor.
func (s *Saga) Quiesce(ctx context.Context, limit time.Duration) error {
	const quietFor = 2 * time.Second
	deadline := time.Now().Add(limit)
	var last string
	quietSince := time.Now()
	for {
		state, busy, err := s.activity(ctx)
		if err != nil {
			return err
		}
		if busy != "" || state != last {
			last, quietSince = state, time.Now()
		}
		if busy == "" && time.Since(quietSince) >= quietFor {
			return nil
		}
		if time.Now().After(deadline) {
			if busy == "" {
				busy = "order statuses still changing"
			}
			return fmt.Errorf("%w within %v: %s", errNotQuiet, limit, busy)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// activity returns a fingerprint of the order statuses and, if something is
// still pending delivery, what.
func (s *Saga) activity(ctx context.Context) (string, string, error) {
	var unpublished, live int
	if err := s.h.pg.QueryRow(ctx, `
		SELECT (SELECT count(*) FROM outbox WHERE published_at IS NULL),
		       (SELECT count(*) FROM reservations WHERE status = 'reserved' AND expires_at >= clock_timestamp() - interval '500 milliseconds')`).
		Scan(&unpublished, &live); err != nil {
		return "", "", err
	}
	var ordersUnpublished, open int
	var fingerprint string
	if err := s.orders.QueryRow(ctx, `
		SELECT (SELECT count(*) FROM outbox WHERE published_at IS NULL),
		       (SELECT count(*) FROM orders WHERE status NOT IN ('confirmed', 'rejected', 'compensated')),
		       coalesce((SELECT string_agg(status || ':' || n, ',' ORDER BY status)
		                 FROM (SELECT status, count(*) n FROM orders GROUP BY status) c), '')`).
		Scan(&ordersUnpublished, &open, &fingerprint); err != nil {
		return "", "", err
	}
	lags, err := s.admin.Lag(ctx, "inventory", "orders")
	if err != nil {
		return "", "", err
	}
	var lag int64
	lags.Each(func(l kadm.DescribedGroupLag) { lag += l.Lag.Total() })
	var busy []string
	if unpublished+ordersUnpublished > 0 {
		busy = append(busy, fmt.Sprintf("%d outbox rows unpublished", unpublished+ordersUnpublished))
	}
	if lag > 0 {
		busy = append(busy, fmt.Sprintf("consumer lag %d", lag))
	}
	if live > 0 {
		busy = append(busy, fmt.Sprintf("%d reservations inside their TTL", live))
	}
	if open > 0 {
		busy = append(busy, fmt.Sprintf("%d orders not finished", open))
	}
	return fingerprint, strings.Join(busy, ", "), nil
}

// SagaRun is one saga load → quiesce → snapshot → check cycle.
type SagaRun struct {
	Strategy string             `json:"strategy"`
	Faults   Faults             `json:"faults"`
	Load     loadgen.Config     `json:"load"`
	Summary  loadgen.Summary    `json:"summary"`
	Ops      checker.OpCounts   `json:"ops"`
	Verdict  map[string]Verdict `json:"verdict"`
	Liveness map[string]Verdict `json:"liveness"`
	// EventLog is the checks of inventory's event log against the stores;
	// absent from results written before the checker read that log.
	EventLog map[string]Verdict `json:"event_log,omitempty"`
	Answers  *checker.Answers   `json:"answers"`
	// Stats are the services' counters over the run; Restarts are container
	// restarts over the run, which is how an injected crash shows up.
	Stats    SagaStats      `json:"stats"`
	Restarts map[string]int `json:"restarts"`
	// Crashes and Absorbed are read from the services' logs since the run
	// started; unlike the counters in Stats, they survive the restarts the
	// run caused.
	Crashes  []Crash        `json:"crashes"`
	Absorbed map[string]int `json:"duplicates_absorbed"`
	// NotQuiet says what was still happening when the harness stopped
	// waiting and took the snapshot anyway.
	NotQuiet string         `json:"not_quiet,omitempty"`
	History  []history.Op   `json:"-"`
	Report   checker.Report `json:"-"`
	State    checker.State  `json:"-"`
}

type SagaStats struct {
	Inventory map[string]int64 `json:"inventory"`
	Order     map[string]int64 `json:"order"`
}

// Execute runs load against the gateway with whatever the services are
// configured with now, waits for the saga to come to rest, and checks it.
// during, if not nil, runs beside the load: the fault being injected.
func (s *Saga) Execute(ctx context.Context, strategy string, faults Faults, stock Stock, cfg loadgen.Config,
	during func(context.Context) error, dir string) (SagaRun, error) {
	r := SagaRun{Strategy: strategy, Faults: faults, Load: cfg}
	runDir := filepath.Join(s.h.Root, "results", "runs", dir)
	if err := os.MkdirAll(runDir, 0o755); err != nil {
		return r, err
	}
	if err := s.Quiesce(ctx, time.Minute); err != nil {
		return r, fmt.Errorf("before the run: %w", err)
	}
	if err := s.Reset(ctx, stock); err != nil {
		return r, err
	}
	before, err := s.stats(ctx)
	if err != nil {
		return r, err
	}
	restartsBefore, err := restarts(ctx)
	if err != nil {
		return r, err
	}
	mark, err := s.h.markDecisions(ctx)
	if err != nil {
		return r, err
	}
	eventsMark, err := s.h.markTopic(ctx, InventoryEventsTopic)
	if err != nil {
		return r, err
	}
	started := time.Now()
	if r.Summary, r.History, err = record(ctx, cfg, Generator{}, during, runDir); err != nil {
		return r, err
	}
	if err := s.Quiesce(ctx, 2*time.Minute); errors.Is(err, errNotQuiet) {
		r.NotQuiet = err.Error()
	} else if err != nil {
		return r, fmt.Errorf("after the run: %w", err)
	}
	after, err := s.stats(ctx)
	if err != nil {
		return r, err
	}
	r.Stats = after.sub(before)
	restartsAfter, err := restarts(ctx)
	if err != nil {
		return r, err
	}
	r.Restarts = map[string]int{}
	for name, n := range restartsAfter {
		r.Restarts[name] = n - restartsBefore[name]
	}
	if r.Crashes, r.Absorbed, err = readLogs(ctx, started); err != nil {
		return r, err
	}
	r.State, err = snapshot.Read(ctx, s.h.pg, s.h.rdb, snapshot.Options{
		TTLElapsed: true,
		StockIn:    StockSourceFor(strategy),
		Saga:       &snapshot.SagaStores{Orders: s.orders, Payments: s.payments},
	})
	if err != nil {
		return r, err
	}
	decisions, err := s.h.decisionsSince(ctx, mark, runDir)
	if err != nil {
		return r, err
	}
	events, err := s.h.inventoryEventsSince(ctx, eventsMark, runDir)
	if err != nil {
		return r, err
	}
	r.Report, r.Ops, r.Verdict, r.Liveness = verdicts(r.History, r.State, decisions)
	checker.CheckEventLog(&r.Report, r.State, events)
	r.EventLog = compact(r.Report.EventLog)
	r.Answers = r.Report.Answers
	return r, writeReport(runDir, r.Report)
}

func (s *Saga) stats(ctx context.Context) (SagaStats, error) {
	var st SagaStats
	var inv struct {
		Saga map[string]int64 `json:"saga"`
	}
	if err := getJSON(ctx, s.h.ServiceURL+"/stats", &inv); err != nil {
		return st, fmt.Errorf("inventory stats: %w", err)
	}
	st.Inventory = inv.Saga
	if err := getJSON(ctx, s.OrderURL+"/stats", &st.Order); err != nil {
		return st, fmt.Errorf("order stats: %w", err)
	}
	return st, nil
}

// sub is per-run counters. A service that restarted during the run started
// its counters from zero, so its delta would be negative: the counts since
// the restart are kept instead, and the restart count says so.
func (st SagaStats) sub(before SagaStats) SagaStats {
	diff := func(a, b map[string]int64) map[string]int64 {
		d := map[string]int64{}
		for k, v := range a {
			if v >= b[k] {
				d[k] = v - b[k]
			} else {
				d[k] = v
			}
		}
		return d
	}
	return SagaStats{Inventory: diff(st.Inventory, before.Inventory), Order: diff(st.Order, before.Order)}
}

func getJSON(ctx context.Context, url string, v any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return err
	}
	// The service may be restarting after an injected crash; a fresh
	// connection each time, and a few tries.
	client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}, Timeout: 5 * time.Second}
	var lastErr error
	for range 50 {
		resp, err := client.Do(req)
		if err == nil {
			err = json.NewDecoder(resp.Body).Decode(v)
			resp.Body.Close()
			if err == nil {
				return nil
			}
		}
		lastErr = err
		time.Sleep(200 * time.Millisecond)
	}
	return lastErr
}

func restarts(ctx context.Context) (map[string]int, error) {
	n := map[string]int{}
	for _, svc := range sagaServices {
		out, err := exec.CommandContext(ctx, "docker", "inspect", "--format", "{{.RestartCount}}", "no-oversell-"+svc+"-1").Output()
		if err != nil {
			return nil, fmt.Errorf("inspect %s: %w", svc, err)
		}
		if n[svc], err = strconv.Atoi(strings.TrimSpace(string(out))); err != nil {
			return nil, err
		}
	}
	return n, nil
}

// Crash is one injected crash as the dying process logged it.
type Crash struct {
	Service string    `json:"service"`
	Point   string    `json:"point"`
	Key     string    `json:"key"`
	At      time.Time `json:"at"`
}

func readLogs(ctx context.Context, since time.Time) ([]Crash, map[string]int, error) {
	var crashes []Crash
	absorbed := map[string]int{}
	for _, svc := range []string{"inventory", "order"} {
		out, err := exec.CommandContext(ctx, "docker", "logs", "--timestamps",
			"--since", since.UTC().Format(time.RFC3339Nano), "no-oversell-"+svc+"-1").CombinedOutput()
		if err != nil {
			return nil, nil, fmt.Errorf("logs %s: %v: %s", svc, err, out)
		}
		for _, line := range strings.Split(string(out), "\n") {
			switch {
			case strings.Contains(line, "duplicate delivery absorbed"):
				absorbed[svc]++
			case strings.Contains(line, "crash point hit"):
				c := Crash{Service: svc, Point: logField(line, "point"), Key: logField(line, "key")}
				ts, _, _ := strings.Cut(line, " ")
				c.At, _ = time.Parse(time.RFC3339Nano, ts)
				crashes = append(crashes, c)
			}
		}
	}
	return crashes, absorbed, nil
}

func logField(line, name string) string {
	_, rest, ok := strings.Cut(line, " "+name+"=")
	if !ok {
		return ""
	}
	v, _, _ := strings.Cut(rest, " ")
	return v
}

// Command is the outbox row that started a purchase's saga, and where the
// purchase ended up.
type Command struct {
	Created   time.Time  `json:"created"`
	Published *time.Time `json:"published"`
	Status    string     `json:"status"`
}

// ReserveCommand reads the order service's outbox row for key's Reserve
// command and the order's status.
func (s *Saga) ReserveCommand(ctx context.Context, key string) (Command, error) {
	var c Command
	err := s.orders.QueryRow(ctx, `
		SELECT x.created_at, x.published_at, o.status
		FROM outbox x JOIN orders o ON o.idempotency_key = x.key
		WHERE x.key = $1 AND x.payload->>'kind' = 'reserve'`, key).Scan(&c.Created, &c.Published, &c.Status)
	return c, err
}
