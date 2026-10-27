//go:build integration

package integration

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/beriltatli/no-oversell/bench"
	"github.com/beriltatli/no-oversell/checker"
	"github.com/beriltatli/no-oversell/loadgen"
)

// The Redis strategy decrements stock in Redis and then inserts the order in
// Postgres, two writes with no transaction between them. A client that gives
// up while the second write waits cancels it, and the unit Redis already gave
// away belongs to no order. Freezing Postgres makes every request in that
// window give up; the checker must see the units disappear, and nothing else.
func TestRedisDualWriteLosesStockWhenClientGivesUp(t *testing.T) {
	const strategy = "redis"
	useStrategy(t, strategy)
	// More stock than arrivals: every request reaches the second write.
	stock := bench.Stock{SKU: sku, Initial: 100_000, PriceCents: priceCents, Buckets: buckets}
	cfg := loadgen.Config{
		URL: harness.ServiceURL, SKU: sku, Rate: 500, Count: 2000,
		Timeout: 2 * time.Second, MaxConns: 512, KeyPrefix: "dual-write-",
	}
	r := execute(t, strategy, stock, cfg, bench.Generator{}, harness.PausePostgres(time.Second, 6*time.Second))

	got := failing(r.Report)
	if !slices.Equal(got, []string{checker.NoStuckStock}) {
		t.Fatalf("failing %v, want exactly [%s]\n%s", got, checker.NoStuckStock, reportText(r.Report))
	}
	v := r.Report.Result(checker.NoStuckStock).Violations
	if len(v) != 1 || v[0].Kind != "units-missing" {
		t.Fatalf("want one units-missing violation, got %+v", v)
	}
	s := r.State.SKUs[0]
	confirmed := 0
	for _, o := range r.State.Orders {
		if o.Status == checker.Confirmed {
			confirmed++
		}
	}
	missing := s.Initial - s.Available - s.Reserved - confirmed
	t.Logf("%.0f/s x %d, postgres frozen 6s from t=1s, client timeout %v: ok=%d unknown=%d (resolved: %d happened, %d not)  redis available=%d  missing=%d\n%s",
		cfg.Rate, cfg.Count, cfg.Timeout, r.Summary.OK, r.Summary.Unknown,
		r.Ops.UnknownHappened, r.Ops.UnknownNotHappened, s.Available, missing, reportText(r.Report))
	writeResult(t, "phase2/redis_dual_write.json", map[string]any{
		"environment":   environment(t),
		"strategy":      strategy,
		"stall":         "docker pause of postgres for 6s starting 1s into the run",
		"run":           r,
		"units_missing": missing,
	})
}

// The same fault with the reconciler on: every claim Redis made while
// Postgres was frozen is rolled forward into an order, so no unit is lost,
// and every buyer who was told "unknown" turns out to have bought.
func TestRedisReconciliationRollsOrphanedClaimsForward(t *testing.T) {
	const strategy = "redis"
	const interval = 200 * time.Millisecond
	if err := harness.UseStrategy(context.Background(), strategy, "RECONCILE_INTERVAL="+interval.String()); err != nil {
		t.Fatal(err)
	}
	// Put the service back without the reconciler for the tests after this
	// one, which expect the dual write open.
	t.Cleanup(func() {
		if err := harness.UseStrategy(context.Background(), strategy); err != nil {
			t.Error(err)
		}
	})
	stock := bench.Stock{SKU: sku, Initial: 100_000, PriceCents: priceCents, Buckets: buckets}
	cfg := loadgen.Config{
		URL: harness.ServiceURL, SKU: sku, Rate: 500, Count: 2000,
		Timeout: 2 * time.Second, MaxConns: 512, KeyPrefix: "reconciled-",
	}
	pause := harness.PausePostgres(time.Second, 6*time.Second)
	// Leave the reconciler a few passes after Postgres is back before the
	// snapshot is taken.
	during := func(ctx context.Context) error {
		if err := pause(ctx); err != nil {
			return err
		}
		time.Sleep(5 * interval)
		return nil
	}
	r := execute(t, strategy, stock, cfg, bench.Generator{}, during)
	if got := failing(r.Report); len(got) > 0 {
		t.Fatalf("failing %v\n%s", got, reportText(r.Report))
	}
	if r.Ops.UnknownHappened == 0 {
		t.Errorf("no unknown purchase was rolled forward: the fault did not open the dual write")
	}
	t.Logf("%.0f/s x %d, postgres frozen 6s from t=1s, client timeout %v, reconcile every %v: ok=%d unknown=%d (resolved: %d happened, %d not)\n%s",
		cfg.Rate, cfg.Count, cfg.Timeout, interval, r.Summary.OK, r.Summary.Unknown,
		r.Ops.UnknownHappened, r.Ops.UnknownNotHappened, reportText(r.Report))
	writeResult(t, "phase4/redis_reconciled.json", map[string]any{
		"environment":        environment(t),
		"strategy":           strategy,
		"stall":              "docker pause of postgres for 6s starting 1s into the run",
		"reconcile_interval": interval.String(),
		"run":                r,
	})
}
