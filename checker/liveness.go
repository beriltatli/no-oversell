package checker

import (
	"fmt"
	"slices"
	"time"

	"github.com/beriltatli/no-oversell/checker/history"
)

// The invariants above are safety: nothing bad happened. Doing nothing is
// always safe, so a system that answers every request with a timeout, or
// "sold out" while units sit on the shelf, passes all of them. The checks
// below are liveness: the good thing happened. Liveness proper ("every
// request is eventually answered") cannot be refuted by a finite history,
// so each check here is bounded, and the bound is part of its
// configuration.
//
// They are reported apart from the safety invariants because a fault
// injected on purpose is expected to break them: a chaos run that answers
// slowly while the database is paused has not sold anything twice.
const (
	Answered       = "every-request-answered"
	NoUndersell    = "no-undersell"
	BoundedLatency = "bounded-latency"
)

// LivenessChecks lists every liveness check in report order.
var LivenessChecks = []string{Answered, NoUndersell, BoundedLatency}

type LivenessConfig struct {
	// MaxUnknownFraction is the share of requests that may end without a
	// definite answer (timeout, connection reset, 5xx).
	MaxUnknownFraction float64 `json:"max_unknown_fraction"`
	// LatencyBound is the p99 every run must stay under, measured from the
	// intended send time. A request with no recorded reply counts as
	// slower than any bound.
	LatencyBound time.Duration `json:"latency_bound_ns"`
}

// DefaultLiveness takes the bounds the Phase 5 sweep uses to call a rate
// sustained (bench/cmd/sweep: goodput at least 95% of offered, p99 at most
// 100ms), so a run inside the measured capacity passes and one past the
// knee fails, for the same reason in both places. In the sweep no run
// sells out, so every request that does not succeed is one the system did
// not answer well; that 5% is the budget here for requests not answered
// at all.
var DefaultLiveness = LivenessConfig{MaxUnknownFraction: 0.05, LatencyBound: 100 * time.Millisecond}

// Decision is one answer as the inventory service wrote it to the event
// log (topic inventory.decisions). Only sold-out decisions are judged; for
// them, Remaining is the SKU's units on the shelf, across every bucket, as
// the read that decided saw them.
type Decision struct {
	Key       string `json:"idempotency_key"`
	SKU       string `json:"sku"`
	Outcome   string `json:"outcome"`
	Remaining int64  `json:"remaining"`
}

// SoldOutReply is how a sold-out answer reaches the client: inventory's
// 409, and the gateway's 409 for a saga inventory rejected.
const SoldOutReply = "409 Conflict"

// SoldOutDecision is the outcome a sold-out decision is logged with.
const SoldOutDecision = "sold_out"

// Answers is every request sorted by what the client was told. Each
// request is in exactly one class, so the four add up to the total.
type Answers struct {
	Total   int `json:"total"`
	Sales   int `json:"sales"`
	SoldOut int `json:"sold_out"`
	Errors  int `json:"errors"`
	Unknown int `json:"unknown"`
	// NoReply counts unknowns for which the client recorded no completion
	// at all; their latency is unbounded.
	NoReply int `json:"no_reply"`
	// P99 is measured from intended send time over every request, the
	// unanswered ones at their timeout. Zero with P99Unbounded set when
	// more than 1% of requests have no completion.
	P99          time.Duration `json:"p99_ns"`
	P99Unbounded bool          `json:"p99_unbounded,omitempty"`
	// AmbiguousPayments counts requests whose charge the provider answered
	// ambiguously, an injected fault; P99WithoutAmbiguous is p99 over the
	// others, so a bound broken only by the fault shows as such. Reported
	// beside the verdict, never instead of it. Zero when the provider
	// recorded no ambiguous answer.
	AmbiguousPayments            int           `json:"ambiguous_payments,omitempty"`
	P99WithoutAmbiguous          time.Duration `json:"p99_without_ambiguous_ns,omitempty"`
	P99WithoutAmbiguousUnbounded bool          `json:"p99_without_ambiguous_unbounded,omitempty"`
	// SoldOutWithStock counts sold-out answers whose deciding read saw
	// units on the shelf; Unlogged, sold-out answers with no decision in
	// the event log.
	SoldOutWithStock int `json:"sold_out_with_stock"`
	Unlogged         int `json:"sold_out_unlogged"`
	// Unsold is initial stock minus confirmed orders, summed over SKUs
	// whose demand reached their stock.
	Unsold int `json:"unsold_with_demand"`
}

// CheckLiveness evaluates the liveness checks into rep. decisions is the
// event log of sold-out decisions; nil means the run kept none, and the
// decision-time half of no-undersell is skipped and says so.
func CheckLiveness(rep *Report, ops []history.Op, s State, decisions []Decision, cfg LivenessConfig) {
	ix := newIndex(ops, s)
	a := classify(ops)
	rep.LivenessConfig = &cfg
	rep.Liveness = []Result{
		ix.answered(&a, cfg),
		ix.noUndersell(&a, decisions),
		boundedLatency(&a, ops, cfg),
	}
	splitAmbiguous(&a, ops, s.AmbiguousKeys)
	rep.Answers = &a
}

func classify(ops []history.Op) Answers {
	a := Answers{Total: len(ops)}
	for _, op := range ops {
		switch {
		case op.Result == history.OK:
			a.Sales++
		case op.Result == history.Fail && op.Err == SoldOutReply:
			a.SoldOut++
		case op.Result == history.Fail:
			a.Errors++
		default:
			a.Unknown++
			if op.Done == 0 {
				a.NoReply++
			}
		}
	}
	return a
}

func (ix *index) answered(a *Answers, cfg LivenessConfig) Result {
	res := Result{Invariant: Answered, Status: Pass}
	res.Note = fmt.Sprintf("%d requests = %d sales + %d sold out + %d errors + %d unknown; at most %g%% unknown allowed",
		a.Total, a.Sales, a.SoldOut, a.Errors, a.Unknown, 100*cfg.MaxUnknownFraction)
	if a.Sales+a.SoldOut+a.Errors+a.Unknown != a.Total {
		res.Violations = append(res.Violations, Violation{
			Kind:   "unaccounted",
			Detail: fmt.Sprintf("%d requests, but the classes add up to %d", a.Total, a.Sales+a.SoldOut+a.Errors+a.Unknown),
		})
	}
	if a.Total > 0 && float64(a.Unknown) > cfg.MaxUnknownFraction*float64(a.Total) {
		v := Violation{
			Kind: "too-many-unknown",
			Detail: fmt.Sprintf("%d of %d requests (%.1f%%) got no definite answer, more than %g%%",
				a.Unknown, a.Total, 100*float64(a.Unknown)/float64(a.Total), 100*cfg.MaxUnknownFraction),
		}
		for _, op := range ix.ops {
			if op.Result != history.Unknown {
				continue
			}
			v.Keys = append(v.Keys, op.Key)
			if len(v.Trace) < 3 {
				v.Trace = append(v.Trace, ix.trace(op.Key)...)
			}
		}
		res.Violations = append(res.Violations, v)
	}
	return res.settle()
}

// noUndersell has two halves. At the end, a SKU asked for at least as many
// times as it has units must have sold every unit. At each sold-out answer,
// the read that decided must have seen an empty shelf. The second catches
// a buyer turned away while stock existed even when a later buyer took
// the unit and the first half passes.
func (ix *index) noUndersell(a *Answers, decisions []Decision) Result {
	res := Result{Invariant: NoUndersell, Status: Pass}
	demand := make(map[string]int)
	for _, op := range ix.ops {
		demand[op.SKU]++
	}
	confirmed := make(map[string]int)
	for _, o := range ix.s.Orders {
		if o.Status == Confirmed {
			confirmed[o.SKU]++
		}
	}
	for _, k := range ix.s.SKUs {
		if demand[k.SKU] < k.Initial || confirmed[k.SKU] >= k.Initial {
			continue
		}
		unsold := k.Initial - confirmed[k.SKU]
		a.Unsold += unsold
		res.Violations = append(res.Violations, Violation{
			Kind: "unsold-with-demand", SKU: k.SKU,
			Detail: fmt.Sprintf("%d requests for %d units, %d sold, %d left unsold", demand[k.SKU], k.Initial, confirmed[k.SKU], unsold),
			Trace: []string{fmt.Sprintf("sku %s: initial=%d available=%d reserved=%d confirmed=%d",
				k.SKU, k.Initial, k.Available, k.Reserved, confirmed[k.SKU])},
		})
	}

	if decisions == nil {
		res.Note = "no decision log: sold-out answers not checked against stock at decision time"
		return res.settle()
	}
	// Per key, the last decision is the one answered: an earlier one
	// belongs to an attempt that failed before its answer was committed.
	last := make(map[string]Decision, len(decisions))
	var soldOut int
	for _, d := range decisions {
		if d.Outcome == SoldOutDecision {
			last[d.Key] = d
			soldOut++
		}
	}
	withStock := Violation{Kind: "sold-out-with-stock"}
	unlogged := Violation{Kind: "sold-out-unlogged"}
	for _, op := range ix.ops {
		if op.Result != history.Fail || op.Err != SoldOutReply {
			continue
		}
		d, ok := last[op.Key]
		switch {
		case !ok:
			unlogged.Keys = append(unlogged.Keys, op.Key)
			if len(unlogged.Trace) < 3 {
				unlogged.Trace = append(unlogged.Trace, ix.trace(op.Key)...)
			}
		case d.Remaining > 0:
			withStock.Keys = append(withStock.Keys, op.Key)
			if len(withStock.Trace) < 3 {
				withStock.Trace = append(withStock.Trace, append(ix.trace(op.Key),
					fmt.Sprintf("decision %s sku=%s: %s with %d units remaining", d.Key, d.SKU, d.Outcome, d.Remaining))...)
			}
		}
	}
	a.SoldOutWithStock, a.Unlogged = len(withStock.Keys), len(unlogged.Keys)
	if n := len(withStock.Keys); n > 0 {
		withStock.Detail = fmt.Sprintf("%d sold-out answers were decided by a read that saw units on the shelf", n)
		res.Violations = append(res.Violations, withStock)
	}
	if n := len(unlogged.Keys); n > 0 {
		// Without its decision the answer cannot be judged, and an answer
		// that cannot be judged is not a pass.
		unlogged.Detail = fmt.Sprintf("%d sold-out answers have no decision in the event log", n)
		res.Violations = append(res.Violations, unlogged)
	}
	res.Note = fmt.Sprintf("%d sold-out answers checked against %d logged sold-out decisions", a.SoldOut, soldOut)
	return res.settle()
}

// p99 is over every op from intended send time; ops with no completion
// sort after every measured one, and unbounded is set when p99 falls among
// them. replied is how many ops completed.
func p99(ops []history.Op) (d time.Duration, replied int, unbounded bool) {
	lat := make([]time.Duration, 0, len(ops))
	for _, op := range ops {
		if op.Done == 0 {
			continue
		}
		lat = append(lat, time.Duration(op.Done-op.Invoke))
	}
	slices.Sort(lat)
	i := len(ops) * 99 / 100
	if i >= len(lat) {
		return 0, len(lat), true
	}
	return lat[i], len(lat), false
}

// splitAmbiguous reports p99 over the requests whose charge was never
// answered ambiguously.
func splitAmbiguous(a *Answers, ops []history.Op, keys []string) {
	if len(keys) == 0 {
		return
	}
	amb := make(map[string]bool, len(keys))
	for _, k := range keys {
		amb[k] = true
	}
	var rest []history.Op
	for _, op := range ops {
		if amb[op.Key] {
			a.AmbiguousPayments++
		} else {
			rest = append(rest, op)
		}
	}
	if len(rest) > 0 {
		a.P99WithoutAmbiguous, _, a.P99WithoutAmbiguousUnbounded = p99(rest)
	}
}

func boundedLatency(a *Answers, ops []history.Op, cfg LivenessConfig) Result {
	res := Result{Invariant: BoundedLatency, Status: Pass}
	if len(ops) == 0 {
		res.Note = "no requests"
		return res
	}
	d, replied, unbounded := p99(ops)
	if unbounded {
		a.P99Unbounded = true
		res.Note = fmt.Sprintf("p99 unbounded: %d of %d requests have no reply; bound %v", len(ops)-replied, len(ops), cfg.LatencyBound)
		res.Violations = append(res.Violations, Violation{Kind: "p99-over-bound", Detail: res.Note})
		return res.settle()
	}
	a.P99 = d
	res.Note = fmt.Sprintf("p99 %s, bound %v", ms(int64(a.P99)), cfg.LatencyBound)
	if a.P99 > cfg.LatencyBound {
		res.Violations = append(res.Violations, Violation{
			Kind:   "p99-over-bound",
			Detail: fmt.Sprintf("p99 %s from intended send time exceeds %v", ms(int64(a.P99)), cfg.LatencyBound),
		})
	}
	return res.settle()
}

// LivenessPassed reports whether no liveness check failed. It says nothing
// when CheckLiveness was not run.
func (r Report) LivenessPassed() bool {
	for _, res := range r.Liveness {
		if res.Status == Fail {
			return false
		}
	}
	return true
}

func (r Report) LivenessResult(check string) Result {
	for _, res := range r.Liveness {
		if res.Invariant == check {
			return res
		}
	}
	return Result{Invariant: check}
}
