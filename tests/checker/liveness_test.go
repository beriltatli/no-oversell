package checker_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/beriltatli/no-oversell/checker"
	"github.com/beriltatli/no-oversell/checker/history"
	"github.com/beriltatli/no-oversell/loadgen"
)

// fakeShop is a system under test small enough to be obviously what it
// claims: one SKU in memory, behind the same HTTP contract as inventory,
// writing a decision for every sold-out answer before replying, as
// inventory does.
type fakeShop struct {
	mu        sync.Mutex
	initial   int
	available int
	version   int64
	orders    []checker.Order
	decisions []checker.Decision
	// buy decides one request. It returns the HTTP status to answer with,
	// or zero to never answer.
	buy func(s *fakeShop, key string) int
}

// sell is the correct behaviour: a unit while there is one, then sold out.
func sell(s *fakeShop, key string) int {
	if s.available == 0 {
		return s.soldOut(key)
	}
	s.available--
	s.version++
	s.orders = append(s.orders, checker.Order{Key: key, SKU: "A", Status: checker.Confirmed, StockVersion: s.version})
	return http.StatusOK
}

func (s *fakeShop) soldOut(key string) int {
	s.decisions = append(s.decisions, checker.Decision{Key: key, SKU: "A", Outcome: "sold_out", Remaining: int64(s.available)})
	return http.StatusConflict
}

func (s *fakeShop) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Key string `json:"idempotency_key"`
	}
	json.NewDecoder(r.Body).Decode(&req)
	s.mu.Lock()
	code := s.buy(s, req.Key)
	s.mu.Unlock()
	if code == 0 {
		<-r.Context().Done()
		return
	}
	w.WriteHeader(code)
}

func (s *fakeShop) state() checker.State {
	return checker.State{
		SKUs:       []checker.SKU{{SKU: "A", Initial: s.initial, Available: s.available, PriceCents: 1000}},
		Orders:     s.orders,
		TTLElapsed: true,
	}
}

// The client gives up after liveTimeout, so every unanswered request is
// recorded at that latency; the bound must lie below it for a timeout to
// count against latency at all, and above what an in-memory shop needs.
const (
	liveTimeout = 200 * time.Millisecond
	liveDemand  = 200
	liveStock   = 50
)

var liveCfg = checker.LivenessConfig{MaxUnknownFraction: 0.05, LatencyBound: 50 * time.Millisecond}

// runShop drives liveDemand purchases at the shop through the real load
// generator and checks the outcome, safety and liveness both.
func runShop(t *testing.T, buy func(*fakeShop, string) int) (checker.Report, []history.Op, *fakeShop) {
	t.Helper()
	shop := &fakeShop{initial: liveStock, available: liveStock, buy: buy}
	srv := httptest.NewServer(shop)
	defer srv.Close()
	var buf bytes.Buffer
	rec := history.NewRecorder(&buf, time.Now())
	_, err := loadgen.Run(context.Background(), loadgen.Config{
		URL: srv.URL, SKU: "A", Rate: 2000, Count: liveDemand,
		Timeout: liveTimeout, MaxConns: 64, KeyPrefix: "live-",
	}, rec)
	if err != nil {
		t.Fatal(err)
	}
	events, err := history.Read(&buf)
	if err != nil {
		t.Fatal(err)
	}
	ops, err := history.Pair(events)
	if err != nil {
		t.Fatal(err)
	}
	shop.mu.Lock()
	defer shop.mu.Unlock()
	rep := checker.Check(ops, shop.state())
	checker.CheckLiveness(&rep, ops, shop.state(), shop.decisions, liveCfg)
	return rep, ops, shop
}

func report(rep checker.Report) string {
	var buf bytes.Buffer
	rep.WriteText(&buf, 1)
	return buf.String()
}

func kinds(res checker.Result) map[string]int {
	k := map[string]int{}
	for _, v := range res.Violations {
		k[v.Kind] += max(len(v.Keys), 1)
	}
	return k
}

// The control: a shop that sells correctly passes everything, so the
// failures below are the fakes' and not the checks'.
func TestLivenessPassesACorrectShop(t *testing.T) {
	rep, _, _ := runShop(t, sell)
	if !rep.Passed() || !rep.LivenessPassed() {
		t.Fatalf("a correct shop failed\n%s", report(rep))
	}
	if a := rep.Answers; a.Sales != liveStock || a.SoldOut != liveDemand-liveStock {
		t.Fatalf("answers %+v, want %d sales and %d sold out", *a, liveStock, liveDemand-liveStock)
	}
}

// A shop that never answers sells nothing, so it oversells nothing, loses
// no order and leaves every timed-out request resolved as not having
// happened: every safety invariant passes. Liveness catches it three ways.
func TestLivenessCatchesAShopThatTimesOut(t *testing.T) {
	rep, _, _ := runShop(t, func(*fakeShop, string) int { return 0 })
	if !rep.Passed() {
		t.Fatalf("safety should pass a shop that does nothing\n%s", report(rep))
	}
	for check, kind := range map[string]string{
		checker.Answered:       "too-many-unknown",
		checker.NoUndersell:    "unsold-with-demand",
		checker.BoundedLatency: "p99-over-bound",
	} {
		if res := rep.LivenessResult(check); res.Status != checker.Fail || kinds(res)[kind] == 0 {
			t.Errorf("%s: %s, want FAIL with %s\n%s", check, res.Status, kind, report(rep))
		}
	}
	if rep.Answers.Unknown != liveDemand {
		t.Errorf("%d unknown answers, want all %d", rep.Answers.Unknown, liveDemand)
	}
}

// A shop that always says sold out answers every request at once and
// definitely, and a definite "no" with nothing taken is safe. Liveness
// catches it by stock: the units stayed on the shelf, and every decision
// was made while they were there.
func TestLivenessCatchesAShopThatIsAlwaysSoldOut(t *testing.T) {
	rep, _, _ := runShop(t, func(s *fakeShop, key string) int { return s.soldOut(key) })
	if !rep.Passed() {
		t.Fatalf("safety should pass a shop that refuses everyone\n%s", report(rep))
	}
	if res := rep.LivenessResult(checker.Answered); res.Status != checker.Pass {
		t.Errorf("every request got a definite answer, yet %s failed\n%s", checker.Answered, report(rep))
	}
	k := kinds(rep.LivenessResult(checker.NoUndersell))
	if k["unsold-with-demand"] == 0 || k["sold-out-with-stock"] != liveDemand {
		t.Errorf("no-undersell violations %v, want unsold-with-demand and all %d sold-out-with-stock\n%s", k, liveDemand, report(rep))
	}
}

// A shop that turns the first buyers away while it has stock, then sells
// every unit to later ones, ends exactly where a correct shop ends. Only
// the decision log shows the buyers who were refused with units on the
// shelf.
func TestLivenessCatchesSoldOutWithStockThatTheFinalStateHides(t *testing.T) {
	var seen int
	rep, _, _ := runShop(t, func(s *fakeShop, key string) int {
		seen++
		if seen <= 10 {
			return s.soldOut(key)
		}
		return sell(s, key)
	})
	k := kinds(rep.LivenessResult(checker.NoUndersell))
	if k["unsold-with-demand"] != 0 || k["sold-out-with-stock"] != 10 {
		t.Errorf("no-undersell violations %v, want only the 10 early refusals\n%s", k, report(rep))
	}
}

// A sold-out answer with no decision behind it cannot be judged, and is
// not passed; with no decision log at all, the check says it was skipped.
func TestLivenessDoesNotPassUnloggedSoldOut(t *testing.T) {
	rep, ops, shop := runShop(t, sell)
	checker.CheckLiveness(&rep, ops, shop.state(), shop.decisions[1:], liveCfg)
	if k := kinds(rep.LivenessResult(checker.NoUndersell)); k["sold-out-unlogged"] != 1 {
		t.Errorf("violations %v, want one sold-out-unlogged", k)
	}
	checker.CheckLiveness(&rep, ops, shop.state(), nil, liveCfg)
	if res := rep.LivenessResult(checker.NoUndersell); res.Status != checker.Pass || res.Note == "" {
		t.Errorf("without a log: %s %q, want PASS with a note that the decision half did not run", res.Status, res.Note)
	}
}
