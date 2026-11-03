// Package checker verifies a recorded client history against the system's
// final state. Like Elle (refs/04_kingsbury_alvaro_2020_elle.pdf) it treats
// the system as a black box and reasons only from what clients observed and
// what can be read back afterwards.
//
// It is far simpler than Elle. Elle infers a dependency graph between
// transactions and searches it for cycles (refs/04 §6); this checker instead
// evaluates domain invariants over the final state, and uses the one piece of
// recoverability the schema offers, each order's installed stock version, to
// produce a witness for lost updates. It cannot detect anomalies that leave
// the final state looking correct.
package checker

import (
	"fmt"
	"slices"
	"sort"

	"github.com/beriltatli/no-oversell/checker/history"
)

const (
	NoOversell        = "no-oversell"
	NoLostOrder       = "no-lost-order"
	NoFalseFailure    = "no-false-failure"
	NoDoubleCharge    = "no-double-charge"
	MoneyConservation = "money-conservation"
	NoStuckStock      = "no-stuck-stock"
	UnknownResolved   = "unknown-resolved"
)

// Invariants lists every invariant in report order.
var Invariants = []string{
	NoOversell, NoLostOrder, NoFalseFailure, NoDoubleCharge,
	MoneyConservation, NoStuckStock, UnknownResolved,
}

type Status string

const (
	Pass Status = "PASS"
	Fail Status = "FAIL"
	Skip Status = "SKIP"
)

type Violation struct {
	Kind   string   `json:"kind"`
	SKU    string   `json:"sku,omitempty"`
	Keys   []string `json:"keys"`
	Detail string   `json:"detail"`
	Trace  []string `json:"trace"`
}

type Result struct {
	Invariant  string      `json:"invariant"`
	Status     Status      `json:"status"`
	Note       string      `json:"note,omitempty"`
	Violations []Violation `json:"violations"`
}

type OpCounts struct {
	Total   int `json:"total"`
	OK      int `json:"ok"`
	Fail    int `json:"fail"`
	Unknown int `json:"unknown"`
	// How the unknown operations resolved in the final state.
	UnknownHappened    int `json:"unknown_happened"`
	UnknownNotHappened int `json:"unknown_not_happened"`
}

type Report struct {
	Ops     OpCounts `json:"ops"`
	Results []Result `json:"results"`
	// Liveness, Answers and LivenessConfig are set by CheckLiveness and
	// never count towards Passed.
	Liveness       []Result        `json:"liveness,omitempty"`
	Answers        *Answers        `json:"answers,omitempty"`
	LivenessConfig *LivenessConfig `json:"liveness_config,omitempty"`
	// EventLog is set by CheckEventLog. Unlike liveness, a failed
	// event-log check is a failed run: the log is what the other services
	// acted on.
	EventLog []Result `json:"event_log,omitempty"`
}

// Passed reports whether no invariant or event-log check failed. Skipped
// ones do not count as failures, which is why the text report always
// prints them.
func (r Report) Passed() bool {
	for _, res := range slices.Concat(r.Results, r.EventLog) {
		if res.Status == Fail {
			return false
		}
	}
	return true
}

func (r Report) Result(invariant string) Result {
	for _, res := range r.Results {
		if res.Invariant == invariant {
			return res
		}
	}
	return Result{Invariant: invariant}
}

// Check evaluates every invariant. It never stops at the first violation:
// a single fault usually breaks several invariants, and seeing which ones
// is most of the diagnosis.
func Check(ops []history.Op, s State) Report {
	ix := newIndex(ops, s)
	rep := Report{Ops: ix.counts()}
	rep.Results = []Result{
		ix.noOversell(),
		ix.noLostOrder(),
		ix.noFalseFailure(),
		ix.noDoubleCharge(),
		ix.moneyConservation(),
		ix.noStuckStock(),
		ix.unknownResolved(&rep.Ops),
	}
	return rep
}

type index struct {
	s       State
	ops     []history.Op
	opByKey map[string]history.Op
	skus    map[string]SKU
	orders  map[string][]Order
	charges map[string][]Charge
	refunds map[string][]Refund
}

func newIndex(ops []history.Op, s State) *index {
	ix := &index{
		s:       s,
		ops:     ops,
		opByKey: make(map[string]history.Op, len(ops)),
		skus:    make(map[string]SKU, len(s.SKUs)),
		orders:  make(map[string][]Order),
		charges: make(map[string][]Charge),
		refunds: make(map[string][]Refund),
	}
	for _, op := range ops {
		ix.opByKey[op.Key] = op
	}
	for _, k := range s.SKUs {
		ix.skus[k.SKU] = k
	}
	for _, o := range s.Orders {
		ix.orders[o.Key] = append(ix.orders[o.Key], o)
	}
	for _, c := range s.Charges {
		ix.charges[c.Key] = append(ix.charges[c.Key], c)
	}
	for _, r := range s.Refunds {
		ix.refunds[r.Key] = append(ix.refunds[r.Key], r)
	}
	return ix
}

func (ix *index) counts() OpCounts {
	c := OpCounts{Total: len(ix.ops)}
	for _, op := range ix.ops {
		switch op.Result {
		case history.OK:
			c.OK++
		case history.Fail:
			c.Fail++
		default:
			c.Unknown++
		}
	}
	return c
}

func (ix *index) net(key string) (charged, refunded int64) {
	for _, c := range ix.charges[key] {
		charged += c.AmountCents
	}
	for _, r := range ix.refunds[key] {
		refunded += r.AmountCents
	}
	return charged, refunded
}

type outcome int

const (
	happened outcome = iota
	notHappened
	unresolved
)

// outcome decides whether the purchase keyed by key took effect, judged
// only by final state. "Happened" requires a confirmed order and, when a
// ledger exists, exactly the price charged net of refunds; "did not happen"
// requires no confirmed order and nothing kept. Anything else is a purchase
// stuck halfway, which no client answer can be consistent with.
func (ix *index) outcome(key string) (outcome, string) {
	orders := ix.orders[key]
	if len(orders) > 1 {
		return unresolved, fmt.Sprintf("%d orders for one key", len(orders))
	}
	charged, refunded := ix.net(key)
	net := charged - refunded
	var o Order
	if len(orders) == 1 {
		o = orders[0]
	}
	switch o.Status {
	case Confirmed:
		if !ix.s.PaymentLedger {
			return happened, ""
		}
		if price := ix.skus[o.SKU].PriceCents; net != price {
			return unresolved, fmt.Sprintf("order confirmed but net charge %d, want %d", net, price)
		}
		return happened, ""
	case Pending:
		return unresolved, "order still pending"
	default:
		if ix.s.PaymentLedger && net != 0 {
			return unresolved, fmt.Sprintf("no confirmed order but net charge %d", net)
		}
		return notHappened, ""
	}
}

func (ix *index) noOversell() Result {
	res := Result{Invariant: NoOversell, Status: Pass}
	confirmed := make(map[string][]Order)
	for _, o := range ix.s.Orders {
		if o.Status == Confirmed {
			confirmed[o.SKU] = append(confirmed[o.SKU], o)
		}
	}
	for _, sku := range sortedKeys(confirmed) {
		orders := confirmed[sku]
		k, known := ix.skus[sku]
		if len(orders) <= k.Initial {
			continue
		}
		v := Violation{Kind: "oversell", SKU: sku}
		if !known {
			v.Kind = "unknown-sku"
		}
		v.Detail = fmt.Sprintf("%d confirmed orders for %d units (%d oversold)",
			len(orders), k.Initial, len(orders)-k.Initial)
		v.Trace = append(v.Trace, fmt.Sprintf("sku %s: initial=%d available=%d reserved=%d confirmed=%d",
			sku, k.Initial, k.Available, k.Reserved, len(orders)))

		witnesses := lostUpdates(orders)
		for _, w := range witnesses {
			v.Keys = append(v.Keys, keysOf(w)...)
		}
		for i, w := range witnesses {
			if i == 3 {
				v.Trace = append(v.Trace, fmt.Sprintf("... %d more lost-update witnesses", len(witnesses)-3))
				break
			}
			v.Trace = append(v.Trace, fmt.Sprintf("lost update: stock version %d of bucket %d installed by %d orders: %s",
				w[0].StockVersion, w[0].Bucket, len(w), abbreviate(keysOf(w), 4)))
			for _, o := range w[:2] {
				v.Trace = append(v.Trace, indent(ix.trace(o.Key))...)
			}
		}
		if len(witnesses) == 0 {
			sort.Slice(orders, func(i, j int) bool { return orders[i].CreatedAt < orders[j].CreatedAt })
			v.Keys = keysOf(orders[k.Initial:])
			v.Trace = append(v.Trace, "no two orders share a stock version; keys are the orders past the initial stock, ranked by insert time")
		}
		res.Violations = append(res.Violations, v)
	}
	return res.settle()
}

// lostUpdates groups orders by the stock version they installed, per
// bucket, and returns every group with more than one member, largest first.
func lostUpdates(orders []Order) [][]Order {
	type slot struct {
		bucket  int
		version int64
	}
	byVersion := make(map[slot][]Order)
	for _, o := range orders {
		s := slot{o.Bucket, o.StockVersion}
		byVersion[s] = append(byVersion[s], o)
	}
	var groups [][]Order
	for _, g := range byVersion {
		if len(g) > 1 {
			sort.Slice(g, func(i, j int) bool { return g[i].Key < g[j].Key })
			groups = append(groups, g)
		}
	}
	sort.Slice(groups, func(i, j int) bool {
		if len(groups[i]) != len(groups[j]) {
			return len(groups[i]) > len(groups[j])
		}
		return groups[i][0].StockVersion < groups[j][0].StockVersion
	})
	return groups
}

func (ix *index) noLostOrder() Result {
	res := Result{Invariant: NoLostOrder, Status: Pass}
	for _, op := range ix.ops {
		if op.Result != history.OK {
			continue
		}
		var confirmed int
		for _, o := range ix.orders[op.Key] {
			if o.Status == Confirmed {
				confirmed++
			}
		}
		if confirmed != 1 {
			res.Violations = append(res.Violations, Violation{
				Kind:   "lost",
				SKU:    op.SKU,
				Keys:   []string{op.Key},
				Detail: fmt.Sprintf("client was told ok; %d confirmed orders exist", confirmed),
				Trace:  ix.trace(op.Key),
			})
		}
	}
	for _, key := range sortedKeys(ix.orders) {
		orders := ix.orders[key]
		if len(orders) > 1 {
			res.Violations = append(res.Violations, Violation{
				Kind: "duplicate", SKU: orders[0].SKU, Keys: []string{key},
				Detail: fmt.Sprintf("%d orders share one idempotency key", len(orders)),
				Trace:  ix.trace(key),
			})
		}
		if _, invoked := ix.opByKey[key]; !invoked {
			res.Violations = append(res.Violations, Violation{
				Kind: "phantom", SKU: orders[0].SKU, Keys: []string{key},
				Detail: "order exists for a key no client ever sent",
				Trace:  ix.trace(key),
			})
		}
	}
	return res.settle()
}

func (ix *index) noFalseFailure() Result {
	res := Result{Invariant: NoFalseFailure, Status: Pass}
	for _, op := range ix.ops {
		if op.Result != history.Fail {
			continue
		}
		if out, why := ix.outcome(op.Key); out != notHappened {
			detail := "client was told the purchase failed, but it took effect"
			if why != "" {
				detail = "client was told the purchase failed, but " + why
			}
			res.Violations = append(res.Violations, Violation{
				Kind: "false-failure", SKU: op.SKU, Keys: []string{op.Key},
				Detail: detail, Trace: ix.trace(op.Key),
			})
		}
	}
	return res.settle()
}

func (ix *index) noDoubleCharge() Result {
	res := Result{Invariant: NoDoubleCharge, Status: Pass}
	if !ix.s.PaymentLedger {
		return Result{Invariant: NoDoubleCharge, Status: Skip, Note: "snapshot has no payment ledger"}
	}
	for _, key := range sortedKeys(ix.charges) {
		if n := len(ix.charges[key]); n > 1 {
			res.Violations = append(res.Violations, Violation{
				Kind: "double-charge", Keys: []string{key},
				Detail: fmt.Sprintf("%d successful charges for one idempotency key", n),
				Trace:  ix.trace(key),
			})
		}
	}
	return res.settle()
}

// moneyConservation is checked per key rather than as a total, so a missing
// charge on one order cannot be hidden by a double charge on another.
func (ix *index) moneyConservation() Result {
	res := Result{Invariant: MoneyConservation, Status: Pass}
	if !ix.s.PaymentLedger {
		return Result{Invariant: MoneyConservation, Status: Skip, Note: "snapshot has no payment ledger"}
	}
	keys := make(map[string]bool)
	for k := range ix.orders {
		keys[k] = true
	}
	for k := range ix.charges {
		keys[k] = true
	}
	for k := range ix.refunds {
		keys[k] = true
	}
	var totalCharged, totalRefunded, totalExpected int64
	for _, key := range sortedKeys(keys) {
		charged, refunded := ix.net(key)
		totalCharged += charged
		totalRefunded += refunded
		var expected int64
		var sku string
		if orders := ix.orders[key]; len(orders) > 0 {
			sku = orders[0].SKU
			for _, o := range orders {
				if o.Status == Confirmed {
					expected += ix.skus[o.SKU].PriceCents
				}
			}
		}
		totalExpected += expected
		var kind string
		switch {
		case refunded > charged:
			kind = "over-refund"
		case charged-refunded > expected:
			kind = "kept-without-order"
		case charged-refunded < expected:
			kind = "confirmed-unpaid"
		default:
			continue
		}
		res.Violations = append(res.Violations, Violation{
			Kind: kind, SKU: sku, Keys: []string{key},
			Detail: fmt.Sprintf("charged %d, refunded %d, expected net %d", charged, refunded, expected),
			Trace:  ix.trace(key),
		})
	}
	res.Note = fmt.Sprintf("charged %d, refunded %d, confirmed value %d", totalCharged, totalRefunded, totalExpected)
	return res.settle()
}

func (ix *index) noStuckStock() Result {
	res := Result{Invariant: NoStuckStock, Status: Pass}
	confirmed := make(map[string]int)
	pending := make(map[string][]string)
	for _, o := range ix.s.Orders {
		switch o.Status {
		case Confirmed:
			confirmed[o.SKU]++
		case Pending:
			pending[o.SKU] = append(pending[o.SKU], o.Key)
		}
	}
	for _, k := range ix.s.SKUs {
		header := fmt.Sprintf("sku %s: initial=%d available=%d reserved=%d confirmed=%d",
			k.SKU, k.Initial, k.Available, k.Reserved, confirmed[k.SKU])
		if k.Available < 0 {
			res.Violations = append(res.Violations, Violation{
				Kind: "negative-available", SKU: k.SKU,
				Detail: fmt.Sprintf("available is %d", k.Available), Trace: []string{header},
			})
		}
		// Every unit is in exactly one place: on the shelf, held by a
		// reservation, or sold. A positive delta means units were created
		// (oversell, double release); a negative one means units vanished
		// (decremented with no order behind them).
		if delta := k.Available + k.Reserved + confirmed[k.SKU] - k.Initial; delta != 0 {
			kind, detail := "units-created", fmt.Sprintf("%d more units accounted for than exist", delta)
			if delta < 0 {
				kind, detail = "units-missing", fmt.Sprintf("%d units are neither available, reserved nor sold", -delta)
			}
			res.Violations = append(res.Violations, Violation{
				Kind: kind, SKU: k.SKU, Detail: detail, Trace: []string{header},
			})
		}
		if ix.s.TTLElapsed && (k.Reserved != 0 || len(pending[k.SKU]) > 0) {
			v := Violation{
				Kind: "stuck-reservation", SKU: k.SKU, Keys: pending[k.SKU],
				Detail: fmt.Sprintf("after every TTL elapsed: reserved=%d, %d pending orders", k.Reserved, len(pending[k.SKU])),
				Trace:  []string{header},
			}
			for i, key := range pending[k.SKU] {
				if i == 3 {
					break
				}
				v.Trace = append(v.Trace, indent(ix.trace(key))...)
			}
			res.Violations = append(res.Violations, v)
		}
	}
	if !ix.s.TTLElapsed {
		res.Note = "snapshot taken before TTLs elapsed: reservations not required to be zero"
	}
	return res.settle()
}

func (ix *index) unknownResolved(counts *OpCounts) Result {
	res := Result{Invariant: UnknownResolved, Status: Pass}
	for _, op := range ix.ops {
		if op.Result != history.Unknown {
			continue
		}
		switch out, why := ix.outcome(op.Key); out {
		case happened:
			counts.UnknownHappened++
		case notHappened:
			counts.UnknownNotHappened++
		default:
			res.Violations = append(res.Violations, Violation{
				Kind: "unresolved", SKU: op.SKU, Keys: []string{op.Key},
				Detail: "unknown operation neither happened nor did not happen: " + why,
				Trace:  ix.trace(op.Key),
			})
		}
	}
	res.Note = fmt.Sprintf("%d unknown: %d happened, %d did not",
		counts.Unknown, counts.UnknownHappened, counts.UnknownNotHappened)
	return res.settle()
}

// trace is everything the history and the final state say about one key.
func (ix *index) trace(key string) []string {
	var lines []string
	if op, ok := ix.opByKey[key]; ok {
		end := fmt.Sprintf("%s@%s", op.Result, ms(op.Done))
		if op.Done == 0 {
			end = string(op.Result)
		}
		if op.Err != "" {
			end += " (" + op.Err + ")"
		}
		lines = append(lines, fmt.Sprintf("op %s %s sku=%s invoke@%s -> %s", key, op.F, op.SKU, ms(op.Invoke), end))
	} else {
		lines = append(lines, fmt.Sprintf("op %s: never invoked by any client", key))
	}
	for _, o := range ix.orders[key] {
		lines = append(lines, fmt.Sprintf("order %s sku=%s status=%s bucket=%d stock_version=%d", key, o.SKU, o.Status, o.Bucket, o.StockVersion))
	}
	for _, c := range ix.charges[key] {
		lines = append(lines, fmt.Sprintf("charge %s key=%s amount=%d", c.ID, key, c.AmountCents))
	}
	for _, r := range ix.refunds[key] {
		lines = append(lines, fmt.Sprintf("refund %s key=%s amount=%d", r.ID, key, r.AmountCents))
	}
	return lines
}

func (r Result) settle() Result {
	if len(r.Violations) > 0 {
		r.Status = Fail
	}
	return r
}

func keysOf(orders []Order) []string {
	keys := make([]string, len(orders))
	for i, o := range orders {
		keys[i] = o.Key
	}
	return keys
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func indent(lines []string) []string {
	out := make([]string, len(lines))
	for i, l := range lines {
		out[i] = "  " + l
	}
	return out
}

func ms(ns int64) string { return fmt.Sprintf("%.3fms", float64(ns)/1e6) }
