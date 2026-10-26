package checker_test

import (
	"bytes"
	"encoding/json"
	"reflect"
	"slices"
	"sort"
	"strings"
	"testing"

	"github.com/beriltatli/no-oversell/checker"
	"github.com/beriltatli/no-oversell/checker/history"
)

func run(t *testing.T, s *scenario) checker.Report {
	t.Helper()
	ops, err := history.Pair(s.events)
	if err != nil {
		t.Fatalf("pair: %v", err)
	}
	return checker.Check(ops, s.state)
}

func failing(rep checker.Report) []string {
	var names []string
	for _, r := range rep.Results {
		if r.Status == checker.Fail {
			names = append(names, r.Invariant)
		}
	}
	sort.Strings(names)
	return names
}

func TestCleanHistoryPasses(t *testing.T) {
	rep := run(t, clean())
	if got := failing(rep); len(got) != 0 {
		var buf bytes.Buffer
		rep.WriteText(&buf, 3)
		t.Fatalf("clean history failed %v\n%s", got, buf.String())
	}
	if rep.Ops.UnknownHappened != 1 || rep.Ops.UnknownNotHappened != 1 {
		t.Errorf("unknown resolution = %d happened, %d not; want 1, 1", rep.Ops.UnknownHappened, rep.Ops.UnknownNotHappened)
	}
}

// Each case injects one fault into the clean history. fails is the exact set
// of invariants that must fail: missing one means the checker is blind to the
// fault, an extra one means it raises false alarms. kind and keys pin the
// primary violation, so a detection for the wrong reason does not count.
var knownViolations = []struct {
	name    string
	build   func() *scenario
	fails   []string
	primary string
	kind    string
	keys    []string
}{
	{
		name: "oversell by lost update",
		// k8 read the same stock as k7 and installed the same version.
		build: func() *scenario {
			return clean().op("k8", history.OK).order("k8", checker.Confirmed, 6).charge("k8", 1000)
		},
		fails:   []string{checker.NoOversell, checker.NoStuckStock},
		primary: checker.NoOversell, kind: "oversell", keys: []string{"k7", "k8"},
	},
	{
		name: "oversell without a lost-update witness",
		build: func() *scenario {
			return clean().op("k8", history.OK).order("k8", checker.Confirmed, 7).charge("k8", 1000)
		},
		fails:   []string{checker.NoOversell, checker.NoStuckStock},
		primary: checker.NoOversell, kind: "oversell", keys: []string{"k8"},
	},
	{
		name: "oversell with negative available",
		build: func() *scenario {
			return clean().stock(3, -1, 0)
		},
		fails:   []string{checker.NoOversell, checker.NoStuckStock},
		primary: checker.NoStuckStock, kind: "negative-available",
	},
	{
		name: "lost order: client told ok, purchase rolled back",
		build: func() *scenario {
			return clean().dropOrder("k2").dropCharge("k2").stock(4, 1, 0)
		},
		fails:   []string{checker.NoLostOrder},
		primary: checker.NoLostOrder, kind: "lost", keys: []string{"k2"},
	},
	{
		name: "lost order: decremented and charged, order row missing",
		build: func() *scenario {
			return clean().dropOrder("k2")
		},
		fails:   []string{checker.MoneyConservation, checker.NoLostOrder, checker.NoStuckStock},
		primary: checker.NoLostOrder, kind: "lost", keys: []string{"k2"},
	},
	{
		name: "duplicate order rows for one key",
		build: func() *scenario {
			return clean().order("k1", checker.Compensated, 9)
		},
		fails:   []string{checker.NoLostOrder},
		primary: checker.NoLostOrder, kind: "duplicate", keys: []string{"k1"},
	},
	{
		name: "phantom order for a key never sent",
		build: func() *scenario {
			return clean().order("k99", checker.Compensated, 9)
		},
		fails:   []string{checker.NoLostOrder},
		primary: checker.NoLostOrder, kind: "phantom", keys: []string{"k99"},
	},
	{
		name: "false failure: told failed, order confirmed and paid",
		build: func() *scenario {
			return clean().dropOp("k7").dropOrder("k7").dropCharge("k7").setStatus("k6", checker.Confirmed).dropRefund("k6")
		},
		fails:   []string{checker.NoFalseFailure},
		primary: checker.NoFalseFailure, kind: "false-failure", keys: []string{"k6"},
	},
	{
		name: "double charge, net amount correct",
		build: func() *scenario {
			s := clean()
			s.state.Charges = append(s.state.Charges, checker.Charge{ID: "ch-k1-again", Key: "k1", AmountCents: 1000})
			return s.refund("k1", 1000)
		},
		fails:   []string{checker.NoDoubleCharge},
		primary: checker.NoDoubleCharge, kind: "double-charge", keys: []string{"k1"},
	},
	{
		name: "money: confirmed order never charged",
		build: func() *scenario {
			return clean().dropCharge("k2")
		},
		fails:   []string{checker.MoneyConservation},
		primary: checker.MoneyConservation, kind: "confirmed-unpaid", keys: []string{"k2"},
	},
	{
		name: "money: refund larger than the charge",
		build: func() *scenario {
			return clean().refund("k1", 1500)
		},
		fails:   []string{checker.MoneyConservation},
		primary: checker.MoneyConservation, kind: "over-refund", keys: []string{"k1"},
	},
	{
		name: "money: charge with no order and no client",
		build: func() *scenario {
			return clean().charge("k77", 1000)
		},
		fails:   []string{checker.MoneyConservation},
		primary: checker.MoneyConservation, kind: "kept-without-order", keys: []string{"k77"},
	},
	{
		name: "money: compensated order never refunded",
		// The client was told it failed and the money stayed: both a money
		// leak and a lie to the client.
		build: func() *scenario {
			return clean().dropRefund("k6")
		},
		fails:   []string{checker.MoneyConservation, checker.NoFalseFailure},
		primary: checker.MoneyConservation, kind: "kept-without-order", keys: []string{"k6"},
	},
	{
		name: "stuck stock: unit decremented with no order behind it",
		build: func() *scenario {
			return clean().stock(5, 0, 0)
		},
		fails:   []string{checker.NoStuckStock},
		primary: checker.NoStuckStock, kind: "units-missing",
	},
	{
		name: "stuck stock: reservation outlived every TTL",
		build: func() *scenario {
			return clean().stock(5, 0, 1).op("k9", history.Unknown).order("k9", checker.Pending, 7)
		},
		fails:   []string{checker.NoStuckStock, checker.UnknownResolved},
		primary: checker.NoStuckStock, kind: "stuck-reservation", keys: []string{"k9"},
	},
	{
		name: "unknown op confirmed but never charged",
		build: func() *scenario {
			return clean().dropCharge("k3")
		},
		fails:   []string{checker.MoneyConservation, checker.UnknownResolved},
		primary: checker.UnknownResolved, kind: "unresolved", keys: []string{"k3"},
	},
	{
		name: "unknown op with no order but money kept",
		build: func() *scenario {
			return clean().charge("k5", 1000)
		},
		fails:   []string{checker.MoneyConservation, checker.UnknownResolved},
		primary: checker.UnknownResolved, kind: "unresolved", keys: []string{"k5"},
	},
}

func TestKnownViolationsAreCaught(t *testing.T) {
	for _, tc := range knownViolations {
		t.Run(tc.name, func(t *testing.T) {
			rep := run(t, tc.build())
			var buf bytes.Buffer
			rep.WriteText(&buf, 2)
			want := slices.Clone(tc.fails)
			sort.Strings(want)
			if got := failing(rep); !reflect.DeepEqual(got, want) {
				t.Fatalf("failing invariants = %v, want %v\n%s", got, want, buf.String())
			}
			v, ok := findViolation(rep.Result(tc.primary), tc.kind)
			if !ok {
				t.Fatalf("%s has no %q violation\n%s", tc.primary, tc.kind, buf.String())
			}
			if tc.keys != nil && !reflect.DeepEqual(v.Keys, tc.keys) {
				t.Fatalf("%s %s keys = %v, want %v", tc.primary, tc.kind, v.Keys, tc.keys)
			}
			if len(v.Trace) == 0 {
				t.Fatalf("%s %s has no trace", tc.primary, tc.kind)
			}
			t.Logf("caught %s/%s keys=%v: %s", tc.primary, tc.kind, v.Keys, v.Detail)
		})
	}
}

func TestLostUpdateTraceNamesBothWriters(t *testing.T) {
	rep := run(t, knownViolations[0].build())
	v, _ := findViolation(rep.Result(checker.NoOversell), "oversell")
	trace := strings.Join(v.Trace, "\n")
	for _, want := range []string{"stock version 6 of bucket 0 installed by 2 orders", "order k7", "order k8"} {
		if !strings.Contains(trace, want) {
			t.Errorf("trace lacks %q:\n%s", want, trace)
		}
	}
}

func TestMoneyInvariantsSkipWithoutLedger(t *testing.T) {
	s := clean()
	s.state.PaymentLedger = false
	s.state.Charges, s.state.Refunds = nil, nil
	rep := run(t, s)
	for _, name := range []string{checker.NoDoubleCharge, checker.MoneyConservation} {
		if got := rep.Result(name).Status; got != checker.Skip {
			t.Errorf("%s = %s without a ledger, want SKIP", name, got)
		}
	}
	if !rep.Passed() {
		t.Errorf("clean history without ledger failed: %v", failing(rep))
	}
}

func TestMalformedHistoriesAreRejected(t *testing.T) {
	cases := map[string][]history.Event{
		"completion without invoke": {{Key: "a", Type: history.OK}},
		"invoked twice":             {{Key: "a", Type: history.Invoke}, {Key: "a", Type: history.Invoke}},
		"completed twice":           {{Key: "a", Type: history.Invoke}, {Key: "a", Type: history.OK}, {Key: "a", Type: history.Fail}},
		"unknown event type":        {{Key: "a", Type: "maybe"}},
	}
	for name, events := range cases {
		if _, err := history.Pair(events); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

// The real pipeline reads histories and snapshots from disk; the verdict
// must not change in transit.
func TestVerdictSurvivesSerialisation(t *testing.T) {
	s := knownViolations[0].build()
	var hist bytes.Buffer
	for _, e := range s.events {
		if err := json.NewEncoder(&hist).Encode(e); err != nil {
			t.Fatal(err)
		}
	}
	stateJSON, err := json.Marshal(s.state)
	if err != nil {
		t.Fatal(err)
	}
	events, err := history.Read(&hist)
	if err != nil {
		t.Fatal(err)
	}
	ops, err := history.Pair(events)
	if err != nil {
		t.Fatal(err)
	}
	var state checker.State
	if err := json.Unmarshal(stateJSON, &state); err != nil {
		t.Fatal(err)
	}
	if got, want := checker.Check(ops, state), run(t, s); !reflect.DeepEqual(got, want) {
		t.Fatalf("verdict changed after round trip")
	}
}

func findViolation(r checker.Result, kind string) (checker.Violation, bool) {
	for _, v := range r.Violations {
		if v.Kind == kind {
			return v, true
		}
	}
	return checker.Violation{}, false
}
