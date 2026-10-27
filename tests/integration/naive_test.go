//go:build integration

package integration

import (
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/beriltatli/no-oversell/bench"
	"github.com/beriltatli/no-oversell/checker"
	"github.com/beriltatli/no-oversell/loadgen"
)

type naiveRun struct {
	bench.Run
	Confirmed int `json:"confirmed_orders"`
	// Witnesses counts stock versions installed by more than one order:
	// each is a separate lost update.
	Witnesses int `json:"lost_update_witnesses"`
}

// The naive strategy must oversell, and the checker must say so, in every
// run. Each purchase is still one atomic transaction, so nothing else may
// fail: any other red invariant would be a checker false positive.
func TestNaiveOversellIsCaughtInEveryRun(t *testing.T) {
	useStrategy(t, "naive")
	// 1000/s, below naive's knee. At 2000/s, its knee, a run sometimes fell
	// into the collapsed state of a metastable failure: 4727 of 5000 requests
	// timed out, only 274 orders were confirmed, and there was no oversell
	// to catch (the checker still failed the run, on units created). The
	// brief's 50,000-in-a-second burst stays as the last run.
	var loads []loadgen.Config
	for i := range 6 {
		cfg := loadgen.Config{
			URL: harness.ServiceURL, SKU: sku, Rate: 1000, Count: 5000,
			Timeout: 5 * time.Second, MaxConns: 256, KeyPrefix: fmt.Sprintf("naive-%d-", i),
		}
		if i == 5 {
			cfg.Rate, cfg.Count = 50000, 50000
		}
		loads = append(loads, cfg)
	}

	want := []string{checker.NoOversell, checker.NoStuckStock}
	var runs []naiveRun
	for i, cfg := range loads {
		r := execute(t, "naive", flashSale(), cfg, bench.Generator{}, nil)
		if got := failing(r.Report); !reflect.DeepEqual(got, want) {
			t.Fatalf("run %d (%.0f/s x %d): failing invariants %v, want %v\n%s",
				i, cfg.Rate, cfg.Count, got, want, reportText(r.Report))
		}
		nr := naiveRun{Run: r}
		versions := make(map[int64]int)
		for _, o := range r.State.Orders {
			if o.Status == checker.Confirmed {
				nr.Confirmed++
				versions[o.StockVersion]++
			}
		}
		for _, n := range versions {
			if n > 1 {
				nr.Witnesses++
			}
		}
		runs = append(runs, nr)
		t.Logf("run %d: %.0f/s x %d  ok=%d fail=%d unknown=%d  confirmed=%d for %d units  lost-update witnesses=%d  generator=%.2f cores",
			i, cfg.Rate, cfg.Count, r.Summary.OK, r.Summary.Fail, r.Summary.Unknown,
			nr.Confirmed, initial, nr.Witnesses, r.Summary.GeneratorCores)
	}
	writeResult(t, "phase1/naive_oversell.json", map[string]any{
		"environment": environment(t),
		"initial":     initial,
		"runs":        runs,
	})
}
