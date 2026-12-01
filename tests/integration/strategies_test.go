//go:build integration

package integration

import (
	"testing"

	"github.com/beriltatli/no-oversell/bench"
	"github.com/beriltatli/no-oversell/checker"
)

type strategyRun struct {
	bench.Run
	// RetryRate is conflicts per claim attempt: the fraction of attempts a
	// concurrent writer aborted.
	RetryRate float64 `json:"retry_rate"`
	// LeftOver is stock still on the shelf after the run.
	LeftOver int `json:"left_over_units"`
}

// Every correct strategy, including the naive code under SERIALIZABLE, must
// pass every invariant on the flash-sale load.
func TestCorrectStrategiesPassFlashSale(t *testing.T) {
	strategies := []string{"naive-serializable", "pessimistic", "optimistic", "redis", "buckets", "buckets-fallback"}
	results := map[string][]strategyRun{}
	for _, strategy := range strategies {
		t.Run(strategy, func(t *testing.T) {
			useStrategy(t, strategy)
			for i, cfg := range flashLoads(strategy) {
				r := execute(t, strategy, flashSale(), cfg, bench.Generator{}, nil)
				if !r.Report.Passed() {
					t.Fatalf("run %d (%.0f/s x %d) failed %v\n%s", i, cfg.Rate, cfg.Count, failing(r.Report), reportText(r.Report))
				}
				// Liveness is recorded, not required: whether a strategy
				// answers this load in time is a measurement. A sold-out
				// answer missing from the event log is a defect of the
				// decision log itself, and is required.
				if r.Answers.Unlogged > 0 {
					t.Fatalf("run %d: %d sold-out answers have no decision in the event log", i, r.Answers.Unlogged)
				}
				t.Logf("run %d liveness: %v  %+v", i, r.Liveness, *r.Answers)
				sr := strategyRun{Run: r, LeftOver: r.State.SKUs[0].Available}
				if r.Counters.Attempts > 0 {
					sr.RetryRate = float64(r.Counters.Conflicts) / float64(r.Counters.Attempts)
				}
				results[strategy] = append(results[strategy], sr)
				t.Logf("run %d: %.0f/s x %d  ok=%d fail=%d unknown=%d (resolved: %d happened, %d not)  attempts=%d conflicts=%d (%.1f%%) exhausted=%d stranded=%d left=%d",
					i, cfg.Rate, cfg.Count, r.Summary.OK, r.Summary.Fail, r.Summary.Unknown,
					r.Ops.UnknownHappened, r.Ops.UnknownNotHappened,
					r.Counters.Attempts, r.Counters.Conflicts, 100*sr.RetryRate, r.Counters.Exhausted,
					r.Counters.Stranded, sr.LeftOver)
			}
		})
	}
	// The SERIALIZABLE control is only a demonstration if the database
	// actually had to abort something.
	var conflicts int64
	for _, r := range results["naive-serializable"] {
		conflicts += r.Counters.Conflicts
	}
	if len(results["naive-serializable"]) > 0 && conflicts == 0 {
		t.Errorf("naive-serializable passed without a single serialization failure: the control showed nothing")
	}
	writeAll(t, "phase2/correctness.json", len(results), len(strategies), map[string]any{
		"environment":     environment(t),
		"stock":           flashSale(),
		"liveness_config": checker.DefaultLiveness,
		"runs":            results,
	})
}
