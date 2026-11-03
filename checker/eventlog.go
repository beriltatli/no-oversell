package checker

import (
	"fmt"
	"sort"
)

// The invariants above judge the stores. The checks below judge the event
// log inventory publishes through its outbox (topic inventory.events), which
// is what every other service acts on: the order service confirms or
// compensates because of these events, not because of inventory's tables.
// A store and its log can disagree only if the outbox broke its one promise,
// that a state change and its event commit together; and a log that sells
// unit 501 has told the order service to ship it, whatever the stores say
// afterwards.
const (
	LogNoOversell       = "log-no-oversell"
	LogAgreesWithStores = "log-agrees-with-stores"
)

// EventLogChecks lists every event-log check in report order.
var EventLogChecks = []string{LogNoOversell, LogAgreesWithStores}

// InventoryEvent is one record of inventory.events as inventory's outbox
// wrote it. The checker keeps its own copy of the format, as it does for
// the stores' schemas, so a change to the services cannot silently change
// what is checked.
type InventoryEvent struct {
	Kind string `json:"kind"`
	Key  string `json:"idempotency_key"`
	SKU  string `json:"sku,omitempty"`
}

// The event kinds the checks read; inventory also writes rejected and
// released, which say nothing about where a unit went.
const (
	EventReserved       = "reserved"
	EventConfirmed      = "confirmed"
	EventConfirmRefused = "confirm_refused"
	EventExpired        = "expired"
)

// CheckEventLog evaluates the event-log checks into rep. events is every
// record published during the run, in any order and with duplicates: the
// relay publishes at least once, so a record seen twice is one event. nil
// means the run did not go through the bus, and both checks are skipped.
func CheckEventLog(rep *Report, s State, events []InventoryEvent) {
	if events == nil {
		note := "the run did not go through the event log"
		rep.EventLog = []Result{
			{Invariant: LogNoOversell, Status: Skip, Note: note, Violations: []Violation{}},
			{Invariant: LogAgreesWithStores, Status: Skip, Note: note, Violations: []Violation{}},
		}
		return
	}
	lg := newEventIndex(events)
	ix := newIndex(nil, s)
	rep.EventLog = []Result{lg.noOversell(ix), lg.agreesWithStores(ix)}
}

type eventIndex struct {
	kinds map[string]map[string]bool
	// sku is the SKU each key reserved, from its reserved event; the other
	// events do not carry it.
	sku map[string]string
}

func newEventIndex(events []InventoryEvent) *eventIndex {
	lg := &eventIndex{kinds: map[string]map[string]bool{}, sku: map[string]string{}}
	for _, e := range events {
		if lg.kinds[e.Key] == nil {
			lg.kinds[e.Key] = map[string]bool{}
		}
		lg.kinds[e.Key][e.Kind] = true
		if e.Kind == EventReserved {
			lg.sku[e.Key] = e.SKU
		}
	}
	return lg
}

func (lg *eventIndex) has(key, kind string) bool { return lg.kinds[key][kind] }

// noOversell counts, per SKU, the purchases the log told the order service
// were sold. A confirmation with no reservation before it cannot be placed
// against any SKU's stock, and is a violation of its own.
func (lg *eventIndex) noOversell(ix *index) Result {
	res := Result{Invariant: LogNoOversell, Status: Pass}
	sold := map[string][]string{}
	for _, key := range sortedKeys(lg.kinds) {
		if !lg.has(key, EventConfirmed) {
			continue
		}
		sku, ok := lg.sku[key]
		if !ok {
			res.Violations = append(res.Violations, Violation{
				Kind:   "confirmed-without-reservation",
				Keys:   []string{key},
				Detail: "the log confirms a purchase it never reserved",
				Trace:  lg.trace(ix, key),
			})
			continue
		}
		sold[sku] = append(sold[sku], key)
	}
	for _, sku := range sortedKeys(sold) {
		keys := sold[sku]
		initial := ix.skus[sku].Initial
		if len(keys) <= initial {
			continue
		}
		res.Violations = append(res.Violations, Violation{
			Kind:   "oversold-in-log",
			SKU:    sku,
			Keys:   keys,
			Detail: fmt.Sprintf("the log confirms %d purchases of %d units", len(keys), initial),
			Trace:  lg.trace(ix, keys[initial]),
		})
	}
	return res.settle()
}

// agreesWithStores holds the log and the stores to one story per purchase.
// Confirm and expiry flip the same reservation with the same conditional
// update, so at most one of them wins; a log holding both, or a refusal
// beside a confirmation, contradicts itself. And a purchase is confirmed in
// the order store exactly when the log confirmed it: the order service
// confirms only on that event, and inventory publishes it only in the
// transaction that made the sale.
func (lg *eventIndex) agreesWithStores(ix *index) Result {
	res := Result{Invariant: LogAgreesWithStores, Status: Pass}
	add := func(kind, key, detail string) {
		res.Violations = append(res.Violations, Violation{
			Kind: kind, SKU: lg.sku[key], Keys: []string{key}, Detail: detail, Trace: lg.trace(ix, key),
		})
	}
	for _, key := range sortedKeys(lg.kinds) {
		if !lg.has(key, EventConfirmed) {
			continue
		}
		if lg.has(key, EventExpired) {
			add("confirmed-and-expired", key, "the log both sold the reservation and returned its unit")
		}
		if lg.has(key, EventConfirmRefused) {
			add("confirmed-and-refused", key, "the log both confirmed the reservation and refused to")
		}
	}
	keys := map[string]bool{}
	for key := range lg.kinds {
		keys[key] = true
	}
	for key := range ix.orders {
		keys[key] = true
	}
	for _, key := range sortedKeys(keys) {
		inLog := lg.has(key, EventConfirmed)
		inStore := false
		for _, o := range ix.orders[key] {
			inStore = inStore || o.Status == Confirmed
		}
		switch {
		case inStore && !inLog:
			add("confirmed-not-logged", key, "the order store holds a confirmed order the log never confirmed")
		case inLog && !inStore:
			add("logged-not-confirmed", key, "the log confirmed a purchase the order store does not hold as confirmed")
		}
	}
	return res.settle()
}

// trace is the purchase's events in the log, then what the stores hold
// for it.
func (lg *eventIndex) trace(ix *index, key string) []string {
	var kinds []string
	for k := range lg.kinds[key] {
		kinds = append(kinds, k)
	}
	sort.Strings(kinds)
	lines := []string{fmt.Sprintf("log %s: %v", key, kinds)}
	if len(ix.orders[key]) == 0 {
		lines = append(lines, "store: no order")
	}
	for _, o := range ix.orders[key] {
		lines = append(lines, fmt.Sprintf("store: order sku=%s status=%s", o.SKU, o.Status))
	}
	return lines
}
