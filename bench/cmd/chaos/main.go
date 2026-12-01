// Command chaos runs every fault scenario against every inventory strategy,
// under load, through the whole saga, and checks every invariant after each
// run: the strategy × fault × invariant matrix.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/beriltatli/no-oversell/bench"
	"github.com/beriltatli/no-oversell/checker"
	"github.com/beriltatli/no-oversell/loadgen"
)

// baseline is on in every cell, so every cell exercises declines, ambiguous
// charges and reservation expiry besides its own fault.
var baseline = bench.Faults{
	PaymentDeclineRate:   0.05,
	PaymentAmbiguousRate: 0.05,
	ReservationTTL:       2 * time.Second,
}

var invariants = []string{
	checker.NoOversell, checker.NoLostOrder, checker.NoFalseFailure, checker.NoDoubleCharge,
	checker.MoneyConservation, checker.NoStuckStock, checker.UnknownResolved,
}

// cell is one strategy under one scenario.
type cell struct {
	Strategy string                   `json:"strategy"`
	Scenario bench.Scenario           `json:"scenario"`
	Load     loadgen.Config           `json:"load"`
	Verdict  map[string]bench.Verdict `json:"verdict"`
	// EventLog is the checks of inventory's event log against the stores.
	EventLog map[string]bench.Verdict `json:"event_log,omitempty"`
	// Liveness is reported beside the verdict, never inside it: a fault
	// injected on purpose is expected to slow answers down.
	Liveness map[string]bench.Verdict `json:"liveness,omitempty"`
	Answers  *checker.Answers         `json:"answers,omitempty"`
	Ops      checker.OpCounts         `json:"ops"`
	Restarts map[string]int           `json:"restarts"`
	Crashes  int                      `json:"crashes"`
	// LostUpdates counts groups of purchases whose decrements installed the
	// same stock version: ground truth for whether a lost update happened at
	// all, which tells a passing naive cell from a blind checker.
	LostUpdates int            `json:"lost_update_witnesses"`
	Absorbed    map[string]int `json:"duplicates_absorbed"`
	// Violations holds the first violation of each failing invariant, with
	// its trace; the full report is in results/runs.
	Violations map[string]checker.Violation `json:"violations,omitempty"`
	NotQuiet   string                       `json:"not_quiet,omitempty"`
	Error      string                       `json:"error,omitempty"`
}

func main() {
	strategies := flag.String("strategies", "naive,naive-serializable,pessimistic,optimistic,redis,buckets,buckets-fallback", "inventory strategies")
	scenarios := flag.String("scenarios", "", "scenarios to run (default all)")
	rate := flag.Float64("rate", 100, "arrival rate per second")
	count := flag.Int("count", 2000, "purchases per cell")
	dir := flag.String("dir", "phase4/chaos", "directory under results/ for one file per cell")
	force := flag.Bool("force", false, "re-run cells that already have a result")
	gate := flag.Bool("gate", false, "the gateway asks inventory whether the shelf is empty before starting a saga")
	flag.Parse()
	baseline.SoldOutGate = *gate

	if err := run(strings.Split(*strategies, ","), *scenarios, *rate, *count, *dir, *force); err != nil {
		fmt.Fprintln(os.Stderr, "chaos:", err)
		os.Exit(1)
	}
}

func run(strategies []string, only string, rate float64, count int, dir string, force bool) error {
	ctx := context.Background()
	h, err := bench.New(ctx)
	if err != nil {
		return err
	}
	defer h.Close()
	s, err := h.Saga(ctx)
	if err != nil {
		return err
	}
	defer s.Close()
	env, err := h.Environment(ctx)
	if err != nil {
		return err
	}
	all := bench.Scenarios(baseline)
	if only != "" {
		names := strings.Split(only, ",")
		all = slices.DeleteFunc(all, func(sc bench.Scenario) bool { return !slices.Contains(names, sc.Name) })
	}
	stock := bench.Stock{SKU: "flash-1", Initial: 500, PriceCents: 4999, Buckets: 8}

	var cells []cell
	for _, strategy := range strategies {
		for _, sc := range all {
			file := filepath.Join(h.Root, "results", dir, strategy, sc.Name+".json")
			var c cell
			if b, err := os.ReadFile(file); err == nil && !force {
				if err := json.Unmarshal(b, &c); err != nil {
					return fmt.Errorf("%s: %w", file, err)
				}
				fmt.Printf("%-19s %-19s already run\n", strategy, sc.Name)
			} else {
				// A host asleep during a cell stops its clocks and cuts its
				// connections, which is not one of the faults under test.
				_, _, thrown, err := bench.Guard{AllowNoise: true}.Keep(ctx, func(int) (time.Duration, error) {
					c = runCell(ctx, s, strategy, sc, stock, rate, count)
					return 0, nil
				})
				for attempt, why := range thrown {
					fmt.Printf("%-19s %-19s attempt %d discarded: %s\n", strategy, sc.Name, attempt, why)
				}
				if err != nil {
					return err
				}
				if err := h.WriteResult(filepath.Join(dir, strategy, sc.Name+".json"), c); err != nil {
					return err
				}
				fmt.Println(row(c))
			}
			cells = append(cells, c)
		}
	}
	fmt.Println()
	fmt.Println(table(cells))
	return h.WriteResult(filepath.Join(filepath.Dir(dir), "chaos_matrix.json"), map[string]any{
		"environment": env,
		"stock":       stock,
		"baseline":    baseline,
		"scenarios":   all,
		"cells":       cells,
	})
}

func runCell(ctx context.Context, s *bench.Saga, strategy string, sc bench.Scenario, stock bench.Stock, rate float64, count int) cell {
	cfg := loadgen.Config{
		URL: s.GatewayURL, SKU: stock.SKU, Rate: rate, Count: count,
		Timeout: 10 * time.Second, MaxConns: 512, KeyPrefix: "chaos-" + strategy + "-" + sc.Name + "-",
	}
	c := cell{Strategy: strategy, Scenario: sc, Load: cfg}
	if err := s.Use(ctx, strategy, sc.Faults); err != nil {
		c.Error = err.Error()
		return c
	}
	var during func(context.Context) error
	if sc.During != nil {
		load := time.Duration(float64(count) / rate * float64(time.Second))
		during = func(ctx context.Context) error { return sc.During(ctx, load) }
	}
	r, err := s.Execute(ctx, strategy, sc.Faults, stock, cfg, during, filepath.Join("chaos", strategy, sc.Name))
	if err != nil {
		c.Error = err.Error()
		return c
	}
	c.Verdict, c.Ops, c.Restarts, c.Absorbed, c.Crashes = r.Verdict, r.Ops, r.Restarts, r.Absorbed, len(r.Crashes)
	c.NotQuiet = r.NotQuiet
	c.EventLog = r.EventLog
	c.Liveness, c.Answers = r.Liveness, r.Answers
	type slot struct {
		bucket  int
		version int64
	}
	seen := map[slot]int{}
	for _, o := range r.State.Orders {
		if o.StockVersion > 0 {
			seen[slot{o.Bucket, o.StockVersion}]++
		}
	}
	for _, n := range seen {
		if n > 1 {
			c.LostUpdates++
		}
	}
	for _, res := range slices.Concat(r.Report.Results, r.Report.EventLog) {
		if res.Status == checker.Fail && len(res.Violations) > 0 {
			if c.Violations == nil {
				c.Violations = map[string]checker.Violation{}
			}
			v := res.Violations[0]
			v.Keys = v.Keys[:min(len(v.Keys), 5)]
			v.Trace = v.Trace[:min(len(v.Trace), 12)]
			c.Violations[res.Invariant] = v
		}
	}
	return c
}

func row(c cell) string {
	if c.Error != "" {
		return fmt.Sprintf("%-19s %-19s ERROR %s", c.Strategy, c.Scenario.Name, c.Error)
	}
	var b strings.Builder
	fmt.Fprintf(&b, "%-19s %-19s", c.Strategy, c.Scenario.Name)
	for _, inv := range invariants {
		fmt.Fprintf(&b, " %-9s", mark(c.Verdict[inv]))
	}
	for _, check := range checker.EventLogChecks {
		fmt.Fprintf(&b, " %-9s", mark(c.EventLog[check]))
	}
	fmt.Fprintf(&b, "  ok=%d fail=%d unknown=%d witnesses=%d", c.Ops.OK, c.Ops.Fail, c.Ops.Unknown, c.LostUpdates)
	for _, check := range checker.LivenessChecks {
		if c.Liveness[check].Status == checker.Fail {
			fmt.Fprintf(&b, " %s=FAIL", check)
		}
	}
	if c.NotQuiet != "" {
		b.WriteString("  (checked before quiet: " + c.NotQuiet + ")")
	}
	return b.String()
}

func mark(v bench.Verdict) string {
	switch v.Status {
	case checker.Pass:
		return "pass"
	case checker.Fail:
		return fmt.Sprintf("FAIL(%d)", v.Violations)
	}
	return strings.ToLower(string(v.Status))
}

func table(cells []cell) string {
	var b strings.Builder
	fmt.Fprintf(&b, "%-19s %-19s", "strategy", "fault")
	for _, inv := range invariants {
		fmt.Fprintf(&b, " %-9s", strings.TrimPrefix(inv, "no-")[:min(9, len(strings.TrimPrefix(inv, "no-")))])
	}
	fmt.Fprintf(&b, " %-9s %-9s", "log-sold", "log-agree")
	b.WriteString("\n")
	for _, c := range cells {
		b.WriteString(row(c))
		b.WriteString("\n")
	}
	return b.String()
}
