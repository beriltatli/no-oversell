package checker_test

import (
	"bytes"
	"slices"
	"testing"

	"github.com/beriltatli/no-oversell/checker"
)

// logShop is a final state and the event log that produced it: two units
// of A, k1 bought and confirmed, k2 reserved and refunded after its payment
// failed, k3 reserved and expired before its payment arrived, k4 turned
// away sold out.
type logShop struct {
	state  checker.State
	events []checker.InventoryEvent
}

func cleanLog() *logShop {
	return &logShop{
		state: checker.State{
			SKUs: []checker.SKU{{SKU: "A", Initial: 2, Available: 1, PriceCents: 1000}},
			Orders: []checker.Order{
				{Key: "k1", SKU: "A", Status: checker.Confirmed},
				{Key: "k2", SKU: "A", Status: checker.Compensated},
				{Key: "k3", SKU: "A", Status: checker.Compensated},
				{Key: "k4", SKU: "A", Status: checker.Compensated},
			},
		},
		events: []checker.InventoryEvent{
			{Kind: checker.EventReserved, Key: "k1", SKU: "A"},
			{Kind: checker.EventReserved, Key: "k2", SKU: "A"},
			{Kind: checker.EventConfirmed, Key: "k1"},
			{Kind: "released", Key: "k2"},
			{Kind: checker.EventReserved, Key: "k3", SKU: "A"},
			{Kind: checker.EventExpired, Key: "k3", SKU: "A"},
			{Kind: checker.EventConfirmRefused, Key: "k3"},
			{Kind: "rejected", Key: "k4", SKU: "A"},
		},
	}
}

func (s *logShop) event(kind, key, sku string) *logShop {
	s.events = append(s.events, checker.InventoryEvent{Kind: kind, Key: key, SKU: sku})
	return s
}

func (s *logShop) status(key string, st checker.OrderStatus) *logShop {
	for i := range s.state.Orders {
		if s.state.Orders[i].Key == key {
			s.state.Orders[i].Status = st
			return s
		}
	}
	s.state.Orders = append(s.state.Orders, checker.Order{Key: key, SKU: "A", Status: st})
	return s
}

func (s *logShop) check() checker.Report {
	var rep checker.Report
	checker.CheckEventLog(&rep, s.state, s.events)
	return rep
}

func failingLog(rep checker.Report) []string {
	var names []string
	for _, r := range rep.EventLog {
		if r.Status == checker.Fail {
			names = append(names, r.Invariant)
		}
	}
	return names
}

func TestCleanEventLogPasses(t *testing.T) {
	rep := cleanLog().check()
	if got := failingLog(rep); len(got) != 0 {
		var buf bytes.Buffer
		rep.WriteText(&buf, 3)
		t.Fatalf("clean log failed %v\n%s", got, buf.String())
	}
	if !rep.Passed() {
		t.Error("Passed() is false for a clean log")
	}
}

// The relay publishes at least once and the chaos suite duplicates every
// message on purpose: a record seen twice is one event, not two sales.
func TestRepublishedEventsAreOneEvent(t *testing.T) {
	s := cleanLog()
	s.events = slices.Concat(s.events, s.events, s.events)
	if got := failingLog(s.check()); len(got) != 0 {
		t.Fatalf("a log published three times failed %v", got)
	}
}

func TestRunWithoutLogIsSkippedNotPassed(t *testing.T) {
	var rep checker.Report
	checker.CheckEventLog(&rep, cleanLog().state, nil)
	if len(rep.EventLog) != len(checker.EventLogChecks) {
		t.Fatalf("got %d event-log results, want %d", len(rep.EventLog), len(checker.EventLogChecks))
	}
	for _, r := range rep.EventLog {
		if r.Status != checker.Skip {
			t.Errorf("%s = %s without a log, want SKIP", r.Invariant, r.Status)
		}
	}
}

// Each case breaks the clean log or its state in one way. fails is the
// exact set of checks that must fail, and kind and keys pin the violation
// that must be among them, as in knownViolations.
var knownLogViolations = []struct {
	name  string
	build func() *logShop
	fails []string
	check string
	kind  string
	keys  []string
}{
	{
		name: "the log sells a third unit of two",
		// The stores were repaired afterwards, or never saw it: the order
		// service has been told to ship it either way.
		build: func() *logShop {
			return cleanLog().event(checker.EventReserved, "k5", "A").event(checker.EventReserved, "k6", "A").
				event(checker.EventConfirmed, "k5", "").event(checker.EventConfirmed, "k6", "").
				status("k5", checker.Confirmed).status("k6", checker.Confirmed)
		},
		fails: []string{checker.LogNoOversell},
		check: checker.LogNoOversell, kind: "oversold-in-log", keys: []string{"k1", "k5", "k6"},
	},
	{
		name: "a confirmation with no reservation",
		build: func() *logShop {
			return cleanLog().event(checker.EventConfirmed, "k9", "").status("k9", checker.Confirmed)
		},
		fails: []string{checker.LogNoOversell},
		check: checker.LogNoOversell, kind: "confirmed-without-reservation", keys: []string{"k9"},
	},
	{
		name: "confirm and expiry both won",
		build: func() *logShop {
			return cleanLog().event(checker.EventExpired, "k1", "A")
		},
		fails: []string{checker.LogAgreesWithStores},
		check: checker.LogAgreesWithStores, kind: "confirmed-and-expired", keys: []string{"k1"},
	},
	{
		name: "confirmed and refused",
		build: func() *logShop {
			return cleanLog().event(checker.EventConfirmRefused, "k1", "")
		},
		fails: []string{checker.LogAgreesWithStores},
		check: checker.LogAgreesWithStores, kind: "confirmed-and-refused", keys: []string{"k1"},
	},
	{
		name: "a sale committed without its event",
		// The outbox's failure: the state change committed, its event did not.
		build: func() *logShop {
			s := cleanLog()
			s.events = slices.DeleteFunc(s.events, func(e checker.InventoryEvent) bool {
				return e.Key == "k1" && e.Kind == checker.EventConfirmed
			})
			return s
		},
		fails: []string{checker.LogAgreesWithStores},
		check: checker.LogAgreesWithStores, kind: "confirmed-not-logged", keys: []string{"k1"},
	},
	{
		name: "an event published for a sale that rolled back",
		build: func() *logShop {
			return cleanLog().event(checker.EventConfirmed, "k2", "")
		},
		fails: []string{checker.LogAgreesWithStores},
		check: checker.LogAgreesWithStores, kind: "logged-not-confirmed", keys: []string{"k2"},
	},
	{
		name: "a confirmed order with no events at all",
		build: func() *logShop {
			return cleanLog().status("k7", checker.Confirmed)
		},
		fails: []string{checker.LogAgreesWithStores},
		check: checker.LogAgreesWithStores, kind: "confirmed-not-logged", keys: []string{"k7"},
	},
}

func TestEventLogCheckCatchesEveryKnownViolation(t *testing.T) {
	for _, tc := range knownLogViolations {
		t.Run(tc.name, func(t *testing.T) {
			rep := tc.build().check()
			var buf bytes.Buffer
			rep.WriteText(&buf, 3)
			if got := failingLog(rep); !slices.Equal(got, tc.fails) {
				t.Fatalf("failing %v, want %v\n%s", got, tc.fails, buf.String())
			}
			if rep.Passed() {
				t.Error("Passed() is true with a failed event-log check")
			}
			for _, r := range rep.EventLog {
				if r.Invariant != tc.check {
					continue
				}
				for _, v := range r.Violations {
					if v.Kind == tc.kind && slices.Equal(v.Keys, tc.keys) {
						if len(v.Trace) == 0 {
							t.Errorf("%s violation has no trace", tc.kind)
						}
						return
					}
				}
			}
			t.Fatalf("no %s violation with keys %v in %s\n%s", tc.kind, tc.keys, tc.check, buf.String())
		})
	}
}
