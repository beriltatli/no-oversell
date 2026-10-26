//go:build integration

package integration

import (
	"reflect"
	"testing"
	"time"

	"github.com/beriltatli/no-oversell/checker"
	"github.com/beriltatli/no-oversell/loadgen"
)

type naiveRun struct {
	run
	Confirmed int `json:"confirmed_orders"`
	// Witnesses counts stock versions installed by more than one order:
	// each is a separate lost update.
	Witnesses int `json:"lost_update_witnesses"`
}

// The naive strategy must oversell, and the checker must say so, in every
// run. Each purchase is still one atomic transaction, so nothing else may
// fail: any other red invariant would be a checker false positive.
func TestNaiveOversellIsCaughtInEveryRun(t *testing.T) {
	env := readEnvironment(t)
	if env.Strategy != "naive" {
		t.Fatalf("inventory runs strategy %q, want naive", env.Strategy)
	}

	// Five runs at a rate this machine sustains, then one at the brief's
	// shape: 50,000 purchases arriving within one second.
	var loads []loadgen.Config
	for i := range 6 {
		cfg := loadgen.Config{
			URL: inventoryURL, SKU: sku, Rate: 2000, Count: 5000,
			Timeout: 5 * time.Second, MaxConns: 256, KeyPrefix: keyPrefix(t.Name(), i),
		}
		if i == 5 {
			cfg.Rate, cfg.Count = 50000, 50000
		}
		loads = append(loads, cfg)
	}

	want := []string{checker.NoOversell, checker.NoStuckStock}
	var runs []naiveRun
	for i, cfg := range loads {
		r := execute(t, cfg)
		if got := failing(r.Report); !reflect.DeepEqual(got, want) {
			t.Fatalf("run %d (%.0f/s x %d): failing invariants %v, want %v\n%s",
				i, cfg.Rate, cfg.Count, got, want, reportText(r.Report))
		}
		nr := naiveRun{run: r}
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
		t.Logf("run %d: %.0f/s x %d  ok=%d fail=%d unknown=%d  confirmed=%d for %d units  lost-update witnesses=%d  generator=%.2f cores  send lag p99=%v",
			i, cfg.Rate, cfg.Count, r.Summary.OK, r.Summary.Fail, r.Summary.Unknown,
			nr.Confirmed, initial, nr.Witnesses, r.Summary.GeneratorCores, r.Summary.SendLagP99)
	}
	writeResult(t, "phase1/naive_oversell.json", map[string]any{
		"environment": env,
		"initial":     initial,
		"runs":        runs,
	})
}

func failing(rep checker.Report) []string {
	var names []string
	for _, res := range rep.Results {
		if res.Status == checker.Fail {
			names = append(names, res.Invariant)
		}
	}
	return names
}
