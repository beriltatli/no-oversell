// Command flashsale measures the brief's scenario directly: 500 units and
// a crowd arriving within one second, against every correct strategy; and
// the price of sharding, stranded stock in the buckets strategy, as a
// function of the number of buckets.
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

const (
	sku     = "flash-1"
	initial = 500
	price   = 4999
)

func main() {
	strategies := flag.String("strategies", "naive-serializable,pessimistic,optimistic,redis,redis-reconciled,buckets,buckets-fallback", "strategies for the burst")
	strandedStrategies := flag.String("stranded-strategies", "buckets,buckets-fallback", "strategies for the stranded-stock study")
	crowd := flag.Int("crowd", 50_000, "buyers in the burst")
	window := flag.Duration("window", time.Second, "the burst's arrivals are spread over this window")
	buckets := flag.String("buckets", "1,2,4,8,16,32,64", "bucket counts for the stranded-stock study")
	demand := flag.String("demand", "1.1,2,10", "buyers per unit for the stranded-stock study")
	reps := flag.Int("reps", 3, "repetitions")
	allowNoise := flag.Bool("allow-noisy-host", false, "measure even when other processes use the host's CPU")
	dir := flag.String("dir", "phase5", "directory under results/")
	force := flag.Bool("force", false, "re-measure what already has a result file")
	contention := flag.Bool("contention", false, "sample Postgres sessions during each burst and skip the stranded-stock study; the samples are load on the database, so these runs explain the burst, they do not replace its latency")
	flag.Parse()

	ctx := context.Background()
	h, err := bench.New(ctx)
	if err != nil {
		fail(err)
	}
	defer h.Close()
	m := &measure{h: h, reps: *reps, dir: *dir, force: *force, contention: *contention,
		guard: bench.Guard{QuietWait: 30 * time.Minute, AllowNoise: *allowNoise}}
	if err := m.burst(ctx, strings.Split(*strategies, ","), *crowd, *window); err != nil {
		fail(err)
	}
	if *contention {
		return
	}
	for _, strategy := range strings.Split(*strandedStrategies, ",") {
		if err := m.stranded(ctx, strategy, ints(*buckets), floats(*demand)); err != nil {
			fail(err)
		}
	}
}

type measure struct {
	h          *bench.Harness
	guard      bench.Guard
	reps       int
	dir        string
	force      bool
	contention bool
}

// burstRep is one flash sale.
type burstRep struct {
	Summary loadgen.Summary `json:"summary"`
	// Latency covers every buyer, timeouts included at the timeout, with no
	// warm-up excluded: a flash sale is all warm-up.
	Latency bench.Point `json:"latency"`
	Sold    int         `json:"units_sold"`
	// SoldOutAfter is when the last successful purchase was answered,
	// measured from the first arrival: how long the sale lasted for the
	// buyers who got a unit.
	SoldOutAfter time.Duration            `json:"sold_out_after_ns"`
	Counters     any                      `json:"counters"`
	Pool         bench.PoolStats          `json:"pool"`
	Verdict      map[string]bench.Verdict `json:"verdict"`
	Liveness     map[string]bench.Verdict `json:"liveness"`
	Answers      *checker.Answers         `json:"answers"`
	Host         bench.Attempt            `json:"host"`
	ContainerCPU map[string]float64       `json:"container_cpu"`
	Contention   *bench.Contention        `json:"contention,omitempty"`
}

func (m *measure) burst(ctx context.Context, strategies []string, crowd int, window time.Duration) error {
	rate := float64(crowd) / window.Seconds()
	for _, strategy := range strategies {
		file := filepath.Join(m.dir, "flashsale", strategy+".json")
		if m.done(file) {
			fmt.Printf("burst %-19s already measured\n", strategy)
			continue
		}
		if err := m.h.UseStrategy(ctx, strategy); err != nil {
			return err
		}
		var reps []burstRep
		for i := range m.reps {
			var r burstRep
			_, host, thrown, err := m.guard.Keep(ctx, func(attempt int) (time.Duration, error) {
				const timeout = 5 * time.Second
				cfg := loadgen.Config{
					URL: m.h.ServiceURL, SKU: sku, Rate: rate, Count: crowd,
					Timeout: timeout, MaxConns: 512,
					KeyPrefix: fmt.Sprintf("flash-%s-%d-%d-", strategy, i, attempt),
				}
				var cpu map[string]float64
				during := bench.SampleContainerCPU(window/2, &cpu)
				var c bench.Contention
				if m.contention {
					during = bench.Both(during, m.h.SampleContention(0, window+timeout, 20*time.Millisecond, &c))
				}
				run, err := m.execute(ctx, strategy, cfg, bench.Stock{SKU: sku, Initial: initial, PriceCents: price, Buckets: 8},
					during, fmt.Sprintf("%s/%s/%d-%d", filepath.Base(m.dir)+"-flashsale", strategy, i, attempt))
				if err != nil {
					return 0, err
				}
				r = burstRep{
					Summary: run.Summary, Latency: bench.Measure(run.History, 0, window),
					Sold: bench.ConfirmedOrders(run.State), SoldOutAfter: bench.LastSale(run.History),
					Counters: run.Counters, Pool: run.Pool, Verdict: run.Verdict,
					Liveness: run.Liveness, Answers: run.Answers, ContainerCPU: cpu,
				}
				if m.contention {
					r.Contention = &c
				}
				return run.Summary.SendLagMax, nil
			})
			for attempt, why := range thrown {
				fmt.Printf("burst %-19s rep %d attempt %d discarded: %s\n", strategy, i, attempt, why)
			}
			if err != nil {
				return fmt.Errorf("burst %s: %w", strategy, err)
			}
			r.Host = host
			reps = append(reps, r)
			fmt.Printf("burst %-19s %d buyers in %v: sold %d  ok=%d fail=%d unknown=%d  p50 %s p99 %s max %s  sold out after %s  gen %.2f cores  %s\n",
				strategy, crowd, window, r.Sold, r.Summary.OK, r.Summary.Fail, r.Summary.Unknown,
				ms(r.Latency.P50), ms(r.Latency.P99), ms(r.Latency.Max), ms(r.SoldOutAfter), r.Summary.GeneratorCores, verdictLine(r.Verdict))
		}
		if err := m.write(ctx, file, map[string]any{
			"strategy": strategy, "crowd": crowd, "window_ns": window, "initial": initial, "reps": reps,
		}); err != nil {
			return err
		}
	}
	return nil
}

// strandedRep is one sale of the buckets strategy at one bucket count.
type strandedRep struct {
	Summary loadgen.Summary `json:"summary"`
	Sold    int             `json:"units_sold"`
	// Unsold is stock left on the shelf after every buyer was answered.
	Unsold int `json:"units_unsold"`
	// Stranded counts buyers told "sold out" while another bucket of the
	// same SKU still held units.
	Stranded int64                    `json:"stranded_answers"`
	Verdict  map[string]bench.Verdict `json:"verdict"`
	Liveness map[string]bench.Verdict `json:"liveness"`
	Answers  *checker.Answers         `json:"answers"`
}

func (m *measure) stranded(ctx context.Context, strategy string, buckets []int, demands []float64) error {
	if err := m.h.UseStrategy(ctx, strategy); err != nil {
		return err
	}
	for _, n := range buckets {
		for _, d := range demands {
			file := filepath.Join(m.dir, "stranded", fmt.Sprintf("%s-%d-demand-%g.json", strategy, n, d))
			if m.done(file) {
				fmt.Printf("stranded %s N=%-3d demand %gx already measured\n", strategy, n, d)
				continue
			}
			buyers := int(d * initial)
			var reps []strandedRep
			for i := range m.reps {
				cfg := loadgen.Config{
					URL: m.h.ServiceURL, SKU: sku, Rate: 2000, Count: buyers,
					Timeout: 5 * time.Second, MaxConns: 512,
					KeyPrefix: fmt.Sprintf("stranded-%s-%d-%g-%d-", strategy, n, d, i),
				}
				// No latency is read from these runs, so a busy host does not
				// matter; a host asleep turns buyers into timeouts.
				var r strandedRep
				_, _, thrown, err := bench.Guard{AllowNoise: true}.Keep(ctx, func(int) (time.Duration, error) {
					run, err := m.execute(ctx, strategy, cfg, bench.Stock{SKU: sku, Initial: initial, PriceCents: price, Buckets: n},
						nil, fmt.Sprintf("stranded/%s/%d/%g/%d", strategy, n, d, i))
					if err != nil {
						return 0, err
					}
					r = strandedRep{
						Summary: run.Summary, Sold: bench.ConfirmedOrders(run.State), Unsold: run.State.SKUs[0].Available,
						Stranded: run.Counters.Stranded, Verdict: run.Verdict,
						Liveness: run.Liveness, Answers: run.Answers,
					}
					return 0, nil
				})
				for attempt, why := range thrown {
					fmt.Printf("stranded N=%-3d demand %gx rep %d attempt %d discarded: %s\n", n, d, i, attempt, why)
				}
				if err != nil {
					return err
				}
				reps = append(reps, r)
				fmt.Printf("stranded %s N=%-3d demand %4gx (%5d buyers): sold %3d  unsold %3d  stranded answers %5d  %s\n",
					strategy, n, d, buyers, r.Sold, r.Unsold, r.Stranded, verdictLine(r.Verdict))
			}
			if err := m.write(ctx, file, map[string]any{
				"strategy": strategy, "buckets": n, "buyers_per_unit": d, "buyers": buyers,
				"initial": initial, "rate": 2000, "reps": reps,
			}); err != nil {
				return err
			}
		}
	}
	return nil
}

func (m *measure) execute(ctx context.Context, strategy string, cfg loadgen.Config, stock bench.Stock,
	during func(context.Context) error, dir string) (bench.Run, error) {
	if err := m.h.Reset(ctx, stock); err != nil {
		return bench.Run{}, err
	}
	return m.h.Execute(ctx, strategy, cfg, bench.Generator{}, during, dir)
}

func (m *measure) done(file string) bool {
	_, err := os.Stat(filepath.Join(m.h.Root, "results", file))
	return err == nil && !m.force
}

func (m *measure) write(ctx context.Context, file string, v map[string]any) error {
	env, err := m.h.Environment(ctx)
	if err != nil {
		return err
	}
	v["environment"] = env
	return m.h.WriteResult(file, v)
}

func verdictLine(v map[string]bench.Verdict) string {
	var failing []string
	for name, x := range v {
		if x.Status == checker.Fail {
			failing = append(failing, name)
		}
	}
	if len(failing) == 0 {
		return "checker PASS"
	}
	slices.Sort(failing)
	return "checker FAIL " + strings.Join(failing, ",")
}

func ms(d time.Duration) string { return fmt.Sprintf("%.1fms", float64(d)/1e6) }

func ints(s string) []int {
	var v []int
	for _, f := range strings.Split(s, ",") {
		n, err := strconv.Atoi(strings.TrimSpace(f))
		if err != nil {
			fail(fmt.Errorf("bad number %q", f))
		}
		v = append(v, n)
	}
	return v
}

func floats(s string) []float64 {
	var v []float64
	for _, f := range strings.Split(s, ",") {
		x, err := strconv.ParseFloat(strings.TrimSpace(f), 64)
		if err != nil {
			fail(fmt.Errorf("bad number %q", f))
		}
		v = append(v, x)
	}
	return v
}

func fail(err error) {
	fmt.Fprintln(os.Stderr, "flashsale:", err)
	os.Exit(1)
}
