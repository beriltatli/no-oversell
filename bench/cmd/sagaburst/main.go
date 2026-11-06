// Command sagaburst runs the flash sale through the whole saga: the crowd the
// inventory endpoint was measured against, at the gateway, with stock that
// sells out. Sagabench measures the saga's capacity with stock for everyone;
// this measures what the crowd hears.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/beriltatli/no-oversell/bench"
	"github.com/beriltatli/no-oversell/checker"
	"github.com/beriltatli/no-oversell/loadgen"
)

const (
	sku     = "flash-1"
	initial = 500
	price   = 4999
)

// rep is one sale.
type rep struct {
	Summary loadgen.Summary `json:"summary"`
	// Latency covers every buyer, with no warm-up excluded: a flash sale is
	// all warm-up.
	Latency      bench.Point              `json:"latency"`
	Sold         int                      `json:"units_sold"`
	Orders       int                      `json:"orders_created"`
	SoldOutAfter time.Duration            `json:"sold_out_after_ns"`
	Ops          checker.OpCounts         `json:"ops"`
	Verdict      map[string]bench.Verdict `json:"verdict"`
	Liveness     map[string]bench.Verdict `json:"liveness"`
	EventLog     map[string]bench.Verdict `json:"event_log"`
	Answers      *checker.Answers         `json:"answers"`
	Host         bench.Attempt            `json:"host"`
	ContainerCPU map[string]float64       `json:"container_cpu"`
	NotQuiet     string                   `json:"not_quiet,omitempty"`
}

func main() {
	strategies := flag.String("strategies", "naive-serializable,pessimistic,optimistic,redis,buckets", "strategies")
	crowd := flag.Int("crowd", 50_000, "buyers in the burst")
	window := flag.Duration("window", time.Second, "the burst's arrivals are spread over this window")
	reps := flag.Int("reps", 3, "repetitions")
	allowNoise := flag.Bool("allow-noisy-host", false, "measure even when other processes use the host's CPU")
	gate := flag.Bool("gate", false, "the gateway asks inventory whether the shelf is empty before starting a saga")
	dir := flag.String("dir", "", "directory under results/ for one file per strategy (default phase6/sagaburst or phase6/sagaburst-gate)")
	force := flag.Bool("force", false, "re-measure strategies that already have a result file")
	flag.Parse()

	if *dir == "" {
		*dir = "phase6/sagaburst"
		if *gate {
			*dir += "-gate"
		}
	}
	if err := run(strings.Split(*strategies, ","), *crowd, *window, *reps, *allowNoise, *gate, *dir, *force); err != nil {
		fmt.Fprintln(os.Stderr, "sagaburst:", err)
		os.Exit(1)
	}
}

func run(strategies []string, crowd int, window time.Duration, reps int, allowNoise, gate bool, dir string, force bool) error {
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
	// As in sagabench: the provider answers cleanly, so what is measured is
	// the saga, not retries of a provider failing on purpose.
	faults := bench.Faults{ReservationTTL: 5 * time.Second, SoldOutGate: gate}
	guard := bench.Guard{QuietWait: 30 * time.Minute, AllowNoise: allowNoise}
	rate := float64(crowd) / window.Seconds()
	for _, strategy := range strategies {
		file := filepath.Join(dir, strategy+".json")
		if _, err := os.Stat(filepath.Join(h.Root, "results", file)); err == nil && !force {
			fmt.Printf("%-19s already measured\n", strategy)
			continue
		}
		if err := s.Use(ctx, strategy, faults); err != nil {
			return err
		}
		var kept []rep
		for i := range reps {
			var r rep
			_, host, thrown, err := guard.Keep(ctx, func(attempt int) (time.Duration, error) {
				cfg := loadgen.Config{
					URL: s.GatewayURL, SKU: sku, Rate: rate, Count: crowd,
					// Longer than the gateway's deadline, so its 504 is what a
					// slow purchase produces.
					Timeout: 10 * time.Second, MaxConns: 512,
					KeyPrefix: fmt.Sprintf("sagaburst-%s-%d-%d-", strategy, i, attempt),
				}
				var cpu map[string]float64
				run, err := s.Execute(ctx, strategy, faults, bench.Stock{SKU: sku, Initial: initial, PriceCents: price, Buckets: 8}, cfg,
					bench.SampleContainerCPU(window/2, &cpu), fmt.Sprintf("%s/%s/%d-%d", filepath.Base(dir), strategy, i, attempt))
				if err != nil {
					return 0, err
				}
				r = rep{
					Summary: run.Summary, Latency: bench.Measure(run.History, 0, window),
					Sold: bench.ConfirmedOrders(run.State), Orders: len(run.State.Orders), SoldOutAfter: bench.LastSale(run.History),
					Ops: run.Ops, Verdict: run.Verdict, Liveness: run.Liveness, EventLog: run.EventLog, Answers: run.Answers,
					ContainerCPU: cpu, NotQuiet: run.NotQuiet,
				}
				return run.Summary.SendLagMax, nil
			})
			for attempt, why := range thrown {
				fmt.Printf("%-19s rep %d attempt %d discarded: %s\n", strategy, i, attempt, why)
			}
			if err != nil {
				return fmt.Errorf("%s: %w", strategy, err)
			}
			r.Host = host
			kept = append(kept, r)
			fmt.Printf("%-19s %d buyers in %v: sold %d orders %d  ok=%d fail=%d unknown=%d  p50 %s p99 %s  last sale %s  %s%s\n",
				strategy, crowd, window, r.Sold, r.Orders, r.Summary.OK, r.Summary.Fail, r.Summary.Unknown,
				ms(r.Latency.P50), ms(r.Latency.P99), ms(r.SoldOutAfter), checks(r), quiet(r))
		}
		if err := h.WriteResult(file, map[string]any{
			"environment": env, "strategy": strategy, "faults": faults, "crowd": crowd, "window_ns": window, "initial": initial,
			"reps": kept,
		}); err != nil {
			return err
		}
	}
	return nil
}

func checks(r rep) string {
	var failed []string
	for _, m := range []map[string]bench.Verdict{r.Verdict, r.EventLog, r.Liveness} {
		for name, v := range m {
			if v.Status == checker.Fail {
				failed = append(failed, name)
			}
		}
	}
	if len(failed) == 0 {
		return "all checks pass"
	}
	return "FAIL " + strings.Join(failed, ",")
}

func quiet(r rep) string {
	if r.NotQuiet == "" {
		return ""
	}
	return "  (checked before quiet: " + r.NotQuiet + ")"
}

func ms(d time.Duration) string { return fmt.Sprintf("%.1fms", float64(d)/1e6) }
