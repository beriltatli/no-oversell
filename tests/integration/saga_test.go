//go:build integration

package integration

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/beriltatli/no-oversell/bench"
	"github.com/beriltatli/no-oversell/checker"
	"github.com/beriltatli/no-oversell/loadgen"
)

// The saga's own failure modes are always on: some charges are declined,
// some time out ambiguously, and reservations expire after two seconds, so
// compensations, refunds and the expiry race all happen in every run.
var sagaBaseline = bench.Faults{
	PaymentDeclineRate:   0.05,
	PaymentAmbiguousRate: 0.05,
	ReservationTTL:       2 * time.Second,
}

// The load sits below the saga's capacity, so the runs show recovery rather
// than queueing: at 300/s with pessimistic, 3000 purchases took about 16 s
// to drain (about 190/s) and most buyers hit the gateway deadline. Phase 5
// measures the capacity properly.
func sagaLoad(s *bench.Saga, prefix string) loadgen.Config {
	return loadgen.Config{
		URL: s.GatewayURL, SKU: sku, Rate: 100, Count: 2000,
		// Longer than the gateway's 8 s deadline, so the gateway's 504 is
		// what a slow purchase produces, not a client-side timeout.
		Timeout: 10 * time.Second, MaxConns: 512, KeyPrefix: prefix,
	}
}

func useSaga(t *testing.T) *bench.Saga {
	t.Helper()
	s, err := harness.Saga(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	return s
}

func runSaga(t *testing.T, s *bench.Saga, strategy string, f bench.Faults, prefix string) bench.SagaRun {
	t.Helper()
	ctx := context.Background()
	if err := s.Use(ctx, strategy, f); err != nil {
		t.Fatal(err)
	}
	cfg := sagaLoad(s, prefix)
	r, err := s.Execute(ctx, strategy, f, flashSale(), cfg, fmt.Sprintf("%s/%s", t.Name(), prefix))
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("%s: %.0f/s x %d  ok=%d fail=%d unknown=%d (resolved: %d happened, %d not)  restarts=%v\n  inventory=%v\n  order=%v",
		strategy, cfg.Rate, cfg.Count, r.Summary.OK, r.Summary.Fail, r.Summary.Unknown,
		r.Ops.UnknownHappened, r.Ops.UnknownNotHappened, r.Restarts, r.Stats.Inventory, r.Stats.Order)
	return r
}

// Every correct strategy keeps every invariant through the whole saga, and
// the naive one is still caught: the bus spreads purchases over eight
// partitions, consumed concurrently, so they still race on the stock row.
func TestSagaKeepsInvariantsWithEveryStrategy(t *testing.T) {
	s := useSaga(t)
	results := map[string]bench.SagaRun{}
	for _, strategy := range []string{"naive", "naive-serializable", "pessimistic", "optimistic", "redis", "buckets"} {
		t.Run(strategy, func(t *testing.T) {
			r := runSaga(t, s, strategy, sagaBaseline, "saga-"+strategy)
			results[strategy] = r
			got := failing(r.Report)
			if strategy == "naive" {
				if !slices.Contains(got, checker.NoOversell) {
					t.Errorf("naive passed no-oversell through the saga; failing %v", got)
				}
				return
			}
			if len(got) > 0 {
				t.Errorf("failing %v\n%s", got, reportText(r.Report))
			}
		})
	}
	writeResult(t, "phase3/saga_strategies.json", map[string]any{
		"environment": environment(t),
		"stock":       flashSale(),
		"runs":        results,
	})
}

// A service that dies right after a commit, before it answers, publishes or
// acknowledges anything. The order service loses the reply to the gateway
// and its relay never ran; inventory loses the offset commit. Recovery is
// the restart: the relay publishes what the dead process committed, the
// bus redelivers what it never acknowledged, and the consumers recognise
// what they already applied.
func TestCrashAfterCommitIsRecoveredByTheOutbox(t *testing.T) {
	s := useSaga(t)
	f := sagaBaseline
	f.OrderCrash = "order.create=0.002,order.paid=0.002"
	f.InventoryCrash = "inventory.reserve=0.002,inventory.confirm=0.002"
	r := runSaga(t, s, "pessimistic", f, "crash")
	if r.Restarts["order"] == 0 || r.Restarts["inventory"] == 0 {
		t.Errorf("no crash happened (restarts %v): the scenario showed nothing", r.Restarts)
	}
	if got := failing(r.Report); len(got) > 0 {
		t.Errorf("failing %v\n%s", got, reportText(r.Report))
	}
	writeResult(t, "phase3/crash_after_commit.json", map[string]any{
		"environment": environment(t),
		"stock":       flashSale(),
		"run":         r,
	})
}

// Both relays publish every message twice. Each consumer must recognise
// every second copy: the number it absorbed equals the number of extra
// copies the other side published.
func TestDuplicateDeliveryIsAbsorbed(t *testing.T) {
	s := useSaga(t)
	f := sagaBaseline
	f.DuplicatePublish = true
	r := runSaga(t, s, "pessimistic", f, "duplicates")
	inv, ord := r.Stats.Inventory, r.Stats.Order
	if ord["published_duplicates"] == 0 || inv["published_duplicates"] == 0 {
		t.Fatalf("nothing was duplicated: inventory %v, order %v", inv, ord)
	}
	if inv["duplicates_absorbed"] != ord["published_duplicates"] {
		t.Errorf("inventory absorbed %d duplicates, order published %d", inv["duplicates_absorbed"], ord["published_duplicates"])
	}
	if ord["duplicates_absorbed"] != inv["published_duplicates"] {
		t.Errorf("order absorbed %d duplicates, inventory published %d", ord["duplicates_absorbed"], inv["published_duplicates"])
	}
	if got := failing(r.Report); len(got) > 0 {
		t.Errorf("failing %v\n%s", got, reportText(r.Report))
	}
	writeResult(t, "phase3/duplicate_delivery.json", map[string]any{
		"environment": environment(t),
		"stock":       flashSale(),
		"run":         r,
	})
}
