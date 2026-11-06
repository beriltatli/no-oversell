// Command sagabench measures purchases end to end, through the gateway, the
// bus, the order service and the payment provider, across arrival rates:
// where the saga's knee is, and whether the inventory strategy moves it.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/beriltatli/no-oversell/bench"
	"github.com/beriltatli/no-oversell/checker"
	"github.com/beriltatli/no-oversell/loadgen"
)

// The same SLO as the single-service sweep, so the two knees compare.
const (
	sloP99     = 100 * time.Millisecond
	sloGoodput = 0.95
)

// The payment provider answers cleanly here: what is measured is the
// saga's own capacity, not the time spent retrying a provider that
// declines or times out on purpose.
var faults = bench.Faults{ReservationTTL: 5 * time.Second}

type rep struct {
	Latency      bench.Point              `json:"latency"`
	Summary      loadgen.Summary          `json:"summary"`
	Verdict      map[string]bench.Verdict `json:"verdict"`
	Liveness     map[string]bench.Verdict `json:"liveness"`
	EventLog     map[string]bench.Verdict `json:"event_log"`
	Answers      *checker.Answers         `json:"answers"`
	Host         bench.Attempt            `json:"host"`
	ContainerCPU map[string]float64       `json:"container_cpu"`
	NotQuiet     string                   `json:"not_quiet,omitempty"`
}

type point struct {
	Rate      float64       `json:"rate"`
	Goodput   float64       `json:"goodput_per_s"`
	P50       time.Duration `json:"p50_ns"`
	P95       time.Duration `json:"p95_ns"`
	P99       time.Duration `json:"p99_ns"`
	Max       time.Duration `json:"max_ns"`
	WithinSLO bool          `json:"within_slo"`
	Reps      []rep         `json:"reps"`
}

func main() {
	strategies := flag.String("strategies", "naive-serializable,pessimistic,optimistic,redis,buckets", "strategies")
	rates := flag.String("rates", "50,100,150,200,300,400", "arrival rates per second")
	duration := flag.Duration("duration", 10*time.Second, "arrival window per repetition")
	warmup := flag.Duration("warmup", 2*time.Second, "leading part of each window excluded from statistics")
	reps := flag.Int("reps", 2, "repetitions per point")
	allowNoise := flag.Bool("allow-noisy-host", false, "measure even when other processes use the host's CPU")
	dir := flag.String("dir", "phase5/saga", "directory under results/ for one file per strategy")
	force := flag.Bool("force", false, "re-measure strategies that already have a result file")
	flag.Parse()

	if err := run(strings.Split(*strategies, ","), parse(*rates), *duration, *warmup, *reps, *allowNoise, *dir, *force); err != nil {
		fmt.Fprintln(os.Stderr, "sagabench:", err)
		os.Exit(1)
	}
}

func run(strategies []string, rates []float64, duration, warmup time.Duration, reps int, allowNoise bool, dir string, force bool) error {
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
	guard := bench.Guard{QuietWait: 30 * time.Minute, AllowNoise: allowNoise}
	for _, strategy := range strategies {
		file := filepath.Join(dir, strategy+".json")
		if _, err := os.Stat(filepath.Join(h.Root, "results", file)); err == nil && !force {
			fmt.Printf("%-19s already measured\n", strategy)
			continue
		}
		if err := s.Use(ctx, strategy, faults); err != nil {
			return err
		}
		var points []point
		var knee, sustained float64
		outside := 0
		for _, rate := range rates {
			if outside == 2 {
				break
			}
			p := point{Rate: rate}
			for i := range reps {
				var r rep
				_, host, thrown, err := guard.Keep(ctx, func(attempt int) (time.Duration, error) {
					count := int(rate * duration.Seconds())
					cfg := loadgen.Config{
						URL: s.GatewayURL, SKU: "flash-1", Rate: rate, Count: count,
						Timeout: 10 * time.Second, MaxConns: 512,
						KeyPrefix: fmt.Sprintf("saga-%s-%.0f-%d-%d-", strategy, rate, i, attempt),
					}
					// Stock for every arrival: each one runs the whole saga,
					// reservation, charge and confirmation, instead of
					// turning into a cheap sold-out answer after unit 500.
					stock := bench.Stock{SKU: cfg.SKU, Initial: count, PriceCents: 4999, Buckets: 8}
					var cpu map[string]float64
					run, err := s.Execute(ctx, strategy, faults, stock, cfg,
						bench.SampleContainerCPU(warmup+(duration-warmup)/2, &cpu),
						fmt.Sprintf("saga/%s/%.0f/%d-%d", strategy, rate, i, attempt))
					if err != nil {
						return 0, err
					}
					r = rep{Latency: bench.Measure(run.History, warmup, duration), Summary: run.Summary,
						Verdict: run.Verdict, Liveness: run.Liveness, EventLog: run.EventLog, Answers: run.Answers,
						ContainerCPU: cpu, NotQuiet: run.NotQuiet}
					return run.Summary.SendLagMax, nil
				})
				for attempt, why := range thrown {
					fmt.Printf("%-19s %5.0f/s rep %d attempt %d discarded: %s\n", strategy, rate, i, attempt, why)
				}
				if err != nil {
					return fmt.Errorf("%s at %.0f/s: %w", strategy, rate, err)
				}
				r.Host = host
				p.Reps = append(p.Reps, r)
			}
			p.median()
			p.WithinSLO = p.Goodput >= sloGoodput*rate && p.P99 <= sloP99
			if p.WithinSLO {
				outside = 0
				if knee == 0 {
					sustained = rate
				}
			} else {
				outside++
				if knee == 0 {
					knee = rate
				}
			}
			points = append(points, p)
			fmt.Printf("%-19s %5.0f/s  goodput %5.0f/s  p50 %8s  p95 %8s  p99 %8s  max %8s  cpu %s  %s\n",
				strategy, rate, p.Goodput, ms(p.P50), ms(p.P95), ms(p.P99), ms(p.Max), cpuLine(p.Reps), verdictLine(p.Reps))
		}
		fmt.Printf("%-19s knee at %.0f/s, sustained %.0f/s\n\n", strategy, knee, sustained)
		if err := h.WriteResult(file, map[string]any{
			"environment": env, "strategy": strategy, "faults": faults,
			"duration_ns": duration, "warmup_ns": warmup, "repetitions": reps,
			"stock":     "initial stock equal to the number of arrivals: every purchase runs the whole saga",
			"knee_rule": fmt.Sprintf("lowest rate where median goodput < %.0f%% of offered or median p99 > %v", 100*sloGoodput, sloP99),
			"points":    points, "knee_rate": knee, "sustained_rate": sustained,
		}); err != nil {
			return err
		}
	}
	return nil
}

func (p *point) median() {
	pick := func(f func(bench.Point) time.Duration) time.Duration {
		var v []time.Duration
		for _, r := range p.Reps {
			v = append(v, f(r.Latency))
		}
		slices.Sort(v)
		return v[len(v)/2]
	}
	p.P50 = pick(func(l bench.Point) time.Duration { return l.P50 })
	p.P95 = pick(func(l bench.Point) time.Duration { return l.P95 })
	p.P99 = pick(func(l bench.Point) time.Duration { return l.P99 })
	p.Max = pick(func(l bench.Point) time.Duration { return l.Max })
	var g []float64
	for _, r := range p.Reps {
		g = append(g, r.Latency.Goodput)
	}
	slices.Sort(g)
	p.Goodput = g[len(g)/2]
}

// cpuLine shows the busiest containers of the first repetition.
func cpuLine(reps []rep) string {
	cpu := reps[0].ContainerCPU
	names := make([]string, 0, len(cpu))
	for n := range cpu {
		names = append(names, n)
	}
	slices.SortFunc(names, func(a, b string) int {
		switch {
		case cpu[a] > cpu[b]:
			return -1
		case cpu[a] < cpu[b]:
			return 1
		}
		return strings.Compare(a, b)
	})
	var parts []string
	for _, n := range names[:min(3, len(names))] {
		parts = append(parts, fmt.Sprintf("%s=%.2f", n, cpu[n]))
	}
	return strings.Join(parts, " ")
}

func verdictLine(reps []rep) string {
	for _, r := range reps {
		for _, v := range r.Verdict {
			if v.Status == checker.Fail {
				return "checker FAIL"
			}
		}
	}
	return "checker PASS"
}

func ms(d time.Duration) string { return fmt.Sprintf("%.1fms", float64(d)/1e6) }

func parse(s string) []float64 {
	var v []float64
	for _, f := range strings.Split(s, ",") {
		x, err := strconv.ParseFloat(strings.TrimSpace(f), 64)
		if err != nil {
			fmt.Fprintln(os.Stderr, "bad rate:", f)
			os.Exit(2)
		}
		v = append(v, x)
	}
	return v
}
