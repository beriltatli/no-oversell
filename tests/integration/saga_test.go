//go:build integration

package integration

import (
	"context"
	"fmt"
	"net/http"
	"slices"
	"strings"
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

func runSaga(t *testing.T, s *bench.Saga, strategy string, f bench.Faults, cfg loadgen.Config) bench.SagaRun {
	t.Helper()
	ctx := context.Background()
	if err := s.Use(ctx, strategy, f); err != nil {
		t.Fatal(err)
	}
	r, err := s.Execute(ctx, strategy, f, flashSale(), cfg, nil, fmt.Sprintf("%s/%s", t.Name(), cfg.KeyPrefix))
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
// Through the saga its lost update can go either way: a lost decrement
// oversells, a lost release (an expiry's increment overwritten by a claim
// computed from an older read) makes units vanish.
//
// Naive gets a burst instead of the steady load. At 100/s two claims rarely
// overlap: in one run of five there was no lost update at all (no two
// reservations shared a stock version, every unit accounted for) and the
// checker rightly passed it. A burst queues on the bus and keeps all eight
// partitions claiming at once, which is the flash sale, and makes the race
// certain.
func TestSagaKeepsInvariantsWithEveryStrategy(t *testing.T) {
	s := useSaga(t)
	results := map[string]bench.SagaRun{}
	strategies := []string{"naive", "naive-serializable", "pessimistic", "optimistic", "redis", "buckets"}
	for _, strategy := range strategies {
		t.Run(strategy, func(t *testing.T) {
			cfg := sagaLoad(s, "saga-"+strategy)
			if strategy == "naive" {
				cfg.Rate = 1000
			}
			r := runSaga(t, s, strategy, sagaBaseline, cfg)
			results[strategy] = r
			got := failing(r.Report)
			if strategy == "naive" {
				if r.Report.Passed() {
					t.Errorf("the checker passed the naive strategy through the saga")
				}
				t.Logf("naive caught by %v\n%s", got, reportText(r.Report))
				return
			}
			if len(got) > 0 {
				t.Errorf("failing %v\n%s", got, reportText(r.Report))
			}
		})
	}
	writeAll(t, "phase3/saga_strategies.json", len(results), len(strategies), map[string]any{
		"environment": environment(t),
		"stock":       flashSale(),
		"runs":        results,
	})
}

// The sold-out gate answers without a saga, so it must not change what the
// checker finds: every invariant holds, every "sold out" it gave has its
// decision in the log, and a buyer who retries a purchase that went through
// hears about that purchase, with the shelf empty or not.
func TestSoldOutGateKeepsEveryInvariant(t *testing.T) {
	s := useSaga(t)
	f := sagaBaseline
	f.SoldOutGate = true
	for _, strategy := range []string{"naive-serializable", "pessimistic", "optimistic", "redis", "buckets"} {
		t.Run(strategy, func(t *testing.T) {
			r := runSaga(t, s, strategy, f, sagaLoad(s, "gate-"+strategy))
			if got := failing(r.Report); len(got) > 0 {
				t.Errorf("failing %v\n%s", got, reportText(r.Report))
			}
			if r.Answers.Unlogged > 0 {
				t.Errorf("%d sold-out answers have no decision in the log", r.Answers.Unlogged)
			}
			if r.Answers.SoldOut == 0 {
				t.Errorf("no buyer heard sold out for %d units: the gate was not exercised", flashSale().Initial)
			}
			var key string
			for _, o := range r.State.Orders {
				if o.Status == checker.Confirmed {
					key = o.Key
					break
				}
			}
			if key == "" {
				t.Fatal("no purchase was confirmed")
			}
			body := fmt.Sprintf(`{"sku":%q,"idempotency_key":%q}`, sku, key)
			resp, err := http.Post(s.GatewayURL+"/buy", "application/json", strings.NewReader(body))
			if err != nil {
				t.Fatal(err)
			}
			resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				t.Errorf("retry of confirmed purchase %s: status %d, want 200", key, resp.StatusCode)
			}
		})
	}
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
	// On every Nth arrival in a process's life, not at random: about 500
	// reservations and confirmations succeed and 2000 orders are created,
	// so each point crashes its service two to four times in every run. At
	// 0.002 per arrival inventory expects two crashes a run and gets none
	// in about one run in seven (e^-2); it got none in two runs in a row,
	// and the test failed for a fault that was never injected.
	f.OrderCrash = "order.create=#500,order.paid=#200"
	f.InventoryCrash = "inventory.reserve=#200,inventory.confirm=#200"
	r := runSaga(t, s, "pessimistic", f, sagaLoad(s, "crash"))

	// For every order whose service died right after committing it, the
	// Reserve command it committed with it went out after the death, from
	// the restarted relay, and the purchase ran to its end.
	ctx := context.Background()
	var created, inventoryCrashes int
	recovered := map[string]bench.Command{}
	for _, c := range r.Crashes {
		t.Logf("crash: %s at %s, key %s, %s", c.Service, c.Point, c.Key, c.At.UTC().Format(time.StampMilli))
		switch c.Point {
		case "order.create":
			created++
			cmd, err := s.ReserveCommand(ctx, c.Key)
			if err != nil {
				t.Fatalf("%s: %v", c.Key, err)
			}
			recovered[c.Key] = cmd
			switch {
			case cmd.Published == nil:
				t.Errorf("%s: Reserve committed at %s never published", c.Key, cmd.Created.UTC().Format(time.StampMilli))
			case cmd.Published.Before(c.At):
				t.Logf("%s: published before the crash (the relay won the race), %s", c.Key, cmd.Published.UTC().Format(time.StampMilli))
			default:
				t.Logf("%s: committed %s, process died %s, published %s by its successor, order %s", c.Key,
					cmd.Created.UTC().Format(time.StampMilli), c.At.UTC().Format(time.StampMilli), cmd.Published.UTC().Format(time.StampMilli), cmd.Status)
			}
			if !slices.Contains([]string{"confirmed", "rejected", "compensated"}, cmd.Status) {
				t.Errorf("%s: order stuck in %s", c.Key, cmd.Status)
			}
		case "inventory.reserve", "inventory.confirm":
			inventoryCrashes++
		}
	}
	if created == 0 || inventoryCrashes == 0 {
		t.Errorf("crashes %v: the scenario did not exercise both services", r.Crashes)
	}
	// Inventory died after committing and before acknowledging, so at least
	// the message it was handling came back and was recognised.
	if r.Absorbed["inventory"] < inventoryCrashes {
		t.Errorf("inventory absorbed %d redeliveries after %d crashes", r.Absorbed["inventory"], inventoryCrashes)
	}
	if got := failing(r.Report); len(got) > 0 {
		t.Errorf("failing %v\n%s", got, reportText(r.Report))
	}
	writeResult(t, "phase3/crash_after_commit.json", map[string]any{
		"environment":         environment(t),
		"stock":               flashSale(),
		"run":                 r,
		"recovered_by_outbox": recovered,
	})
}

// Both relays publish every message twice. Each consumer must recognise
// every second copy: the number it absorbed equals the number of extra
// copies the other side published.
func TestDuplicateDeliveryIsAbsorbed(t *testing.T) {
	s := useSaga(t)
	f := sagaBaseline
	f.DuplicatePublish = true
	r := runSaga(t, s, "pessimistic", f, sagaLoad(s, "duplicates"))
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
	if r.Absorbed["inventory"] != int(inv["duplicates_absorbed"]) || r.Absorbed["order"] != int(ord["duplicates_absorbed"]) {
		t.Errorf("logged absorptions %v disagree with the counters", r.Absorbed)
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
