//go:build integration

package integration

import (
	"context"
	"testing"
	"time"

	"github.com/beriltatli/no-oversell/bench"
	"github.com/beriltatli/no-oversell/loadgen"
)

// Same system, same schedule, same one-second database stall; only the
// generator differs. The closed-loop users stop sending while the database
// is frozen, so the stall reaches them as a handful of slow requests; the
// open-loop arrivals keep coming and every one of them waits.
func TestClosedLoopHidesTheStall(t *testing.T) {
	const (
		strategy = "pessimistic"
		rate     = 500
		duration = 10 * time.Second
		warmup   = time.Second
		users    = 16
	)
	useStrategy(t, strategy)
	// The stall makes open-loop p99 large on any machine; a busy host can
	// also inflate closed-loop p99 and hide the contrast, so record it.
	noise, err := bench.SampleHostNoise(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if noise.Cores > bench.NoiseLimit {
		t.Logf("host busy outside the experiment: %.2f cores, mostly %s", noise.Cores, noise.Top)
	}
	stock := bench.Stock{SKU: sku, Initial: 1_000_000, PriceCents: priceCents, Buckets: buckets}

	measure := func(gen bench.Generator, prefix string) (bench.Run, bench.Point) {
		cfg := loadgen.Config{
			URL: harness.ServiceURL, SKU: sku, Rate: rate, Count: int(rate * duration.Seconds()),
			Timeout: 5 * time.Second, MaxConns: 256, KeyPrefix: prefix,
		}
		r := execute(t, strategy, stock, cfg, gen, harness.PausePostgres(4*time.Second, time.Second))
		if !r.Report.Passed() {
			t.Fatalf("%s run failed %v\n%s", gen, failing(r.Report), reportText(r.Report))
		}
		return r, bench.Measure(r.History, warmup, duration)
	}
	openRun, open := measure(bench.Generator{}, "co-open-")
	closedRun, closed := measure(bench.Generator{ClosedUsers: users}, "co-closed-")

	for _, x := range []struct {
		name string
		r    bench.Run
		p    bench.Point
	}{{"open-loop", openRun, open}, {"closed-loop", closedRun, closed}} {
		t.Logf("%-12s sent=%d in window=%d  p50=%v p95=%v p99=%v max=%v  goodput=%.0f/s  generator=%.2f cores",
			x.name, x.r.Summary.OK+x.r.Summary.Fail+x.r.Summary.Unknown, x.p.Latencies,
			x.p.P50, x.p.P95, x.p.P99, x.p.Max, x.p.Goodput, x.r.Summary.GeneratorCores)
	}
	// The stall is one second; open-loop arrivals during it wait up to that
	// long, and they are 10% of the window, so p99 must show it.
	if open.P99 < 500*time.Millisecond {
		t.Errorf("open-loop p99 %v does not show a one-second stall", open.P99)
	}
	if closed.P99*5 > open.P99 {
		t.Errorf("closed-loop p99 %v is within 5x of open-loop p99 %v: no coordinated omission shown", closed.P99, open.P99)
	}
	writeResult(t, "phase2/coordinated_omission.json", map[string]any{
		"environment": environment(t),
		"strategy":    strategy,
		"stall":       "docker pause of postgres for 1s starting 4s into the run",
		"host_noise":  noise,
		"warmup_ns":   warmup,
		"open_loop":   map[string]any{"run": openRun, "latency": open},
		"closed_loop": map[string]any{"users": users, "run": closedRun, "latency": closed},
	})
}
