package checker_test

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/beriltatli/no-oversell/checker"
	"github.com/beriltatli/no-oversell/checker/history"
)

// randomClean simulates a correct system selling one SKU, including
// declined payments, refunds after compensation, sold-out rejections and
// clients that time out or never see a reply.
func randomClean(r *rand.Rand) *scenario {
	initial := 3 + r.IntN(8)
	s := &scenario{state: checker.State{
		SKUs:          []checker.SKU{{SKU: "A", PriceCents: 1000}},
		PaymentLedger: true,
		TTLElapsed:    true,
	}}
	seen := func(real history.Type) history.Type {
		switch r.IntN(6) {
		case 0:
			return history.Unknown
		case 1:
			return ""
		}
		return real
	}
	available, version := initial, int64(0)
	for i := range 10 + r.IntN(30) {
		key := fmt.Sprintf("r%03d", i)
		if available == 0 {
			s.op(key, seen(history.Fail))
			continue
		}
		available--
		version++
		switch r.IntN(4) {
		case 0:
			s.op(key, seen(history.Fail)).order(key, checker.Compensated, version)
			version++
			available++
		case 1:
			s.op(key, seen(history.Fail)).order(key, checker.Compensated, version).charge(key, 1000).refund(key, 1000)
			version++
			available++
		default:
			s.op(key, seen(history.OK)).order(key, checker.Confirmed, version).charge(key, 1000)
		}
	}
	return s.stock(initial, available, 0)
}

func opsWith(s *scenario, result history.Type) []string {
	ops, _ := history.Pair(s.events)
	var keys []string
	for _, op := range ops {
		if op.Result == result {
			keys = append(keys, op.Key)
		}
	}
	return keys
}

func ordersWith(s *scenario, status checker.OrderStatus) []checker.Order {
	var orders []checker.Order
	for _, o := range s.state.Orders {
		if o.Status == status {
			orders = append(orders, o)
		}
	}
	return orders
}

// A mutation injects one fault and names the invariant that must catch it
// and the key it must blame ("" when the fault has no key, e.g. a lost unit).
type mutation func(r *rand.Rand, s *scenario) (invariant, key string, applicable bool)

var mutations = map[string]mutation{
	"oversell": func(r *rand.Rand, s *scenario) (string, string, bool) {
		confirmed := ordersWith(s, checker.Confirmed)
		if len(confirmed) == 0 {
			return "", "", false
		}
		victim := confirmed[r.IntN(len(confirmed))]
		var key string
		for i := range s.state.SKUs[0].Initial - len(confirmed) + 1 {
			key = fmt.Sprintf("x%03d", i)
			s.op(key, history.OK).order(key, checker.Confirmed, victim.StockVersion).charge(key, 1000)
		}
		return checker.NoOversell, key, true
	},
	"lost order": func(r *rand.Rand, s *scenario) (string, string, bool) {
		ok := opsWith(s, history.OK)
		if len(ok) == 0 {
			return "", "", false
		}
		key := ok[r.IntN(len(ok))]
		s.dropOrder(key)
		return checker.NoLostOrder, key, true
	},
	"duplicate order": func(r *rand.Rand, s *scenario) (string, string, bool) {
		if len(s.state.Orders) == 0 {
			return "", "", false
		}
		o := s.state.Orders[r.IntN(len(s.state.Orders))]
		s.order(o.Key, checker.Compensated, o.StockVersion+1000)
		return checker.NoLostOrder, o.Key, true
	},
	"phantom order": func(r *rand.Rand, s *scenario) (string, string, bool) {
		s.order("ghost", checker.Compensated, 1000)
		return checker.NoLostOrder, "ghost", true
	},
	"false failure": func(r *rand.Rand, s *scenario) (string, string, bool) {
		failed := opsWith(s, history.Fail)
		if len(failed) == 0 {
			return "", "", false
		}
		key := failed[r.IntN(len(failed))]
		s.dropOrder(key).dropCharge(key).dropRefund(key).order(key, checker.Confirmed, 1000).charge(key, 1000)
		return checker.NoFalseFailure, key, true
	},
	"double charge": func(r *rand.Rand, s *scenario) (string, string, bool) {
		if len(s.state.Charges) == 0 {
			return "", "", false
		}
		c := s.state.Charges[r.IntN(len(s.state.Charges))]
		s.state.Charges = append(s.state.Charges, checker.Charge{ID: c.ID + "-dup", Key: c.Key, AmountCents: c.AmountCents})
		return checker.NoDoubleCharge, c.Key, true
	},
	"wrong amount": func(r *rand.Rand, s *scenario) (string, string, bool) {
		if len(s.state.Charges) == 0 {
			return "", "", false
		}
		i := r.IntN(len(s.state.Charges))
		s.state.Charges[i].AmountCents += int64(1 + r.IntN(999))
		return checker.MoneyConservation, s.state.Charges[i].Key, true
	},
	"unit vanished": func(r *rand.Rand, s *scenario) (string, string, bool) {
		s.state.SKUs[0].Initial++
		return checker.NoStuckStock, "", true
	},
	"stuck reservation": func(r *rand.Rand, s *scenario) (string, string, bool) {
		s.state.SKUs[0].Initial++
		s.state.SKUs[0].Reserved++
		s.op("held", history.Unknown).order("held", checker.Pending, 1000)
		return checker.NoStuckStock, "held", true
	},
	"unknown left half-done": func(r *rand.Rand, s *scenario) (string, string, bool) {
		unknown := opsWith(s, history.Unknown)
		if len(unknown) == 0 {
			return "", "", false
		}
		key := unknown[r.IntN(len(unknown))]
		// Dropping both a charge and its refund would leave a consistent
		// "did not happen"; dropping only the charge leaves it half-done.
		if slices.ContainsFunc(s.state.Charges, func(c checker.Charge) bool { return c.Key == key }) {
			s.dropCharge(key)
		} else {
			s.charge(key, 1000)
		}
		return checker.UnknownResolved, key, true
	},
}

func TestRandomCleanHistoriesPass(t *testing.T) {
	for seed := range uint64(500) {
		s := randomClean(rand.New(rand.NewPCG(seed, 0)))
		if rep := run(t, s); !rep.Passed() {
			var buf bytes.Buffer
			rep.WriteText(&buf, 2)
			t.Fatalf("seed %d: correct simulated system failed %v\n%s", seed, failing(rep), buf.String())
		}
	}
}

func TestEveryInjectedFaultIsCaught(t *testing.T) {
	for name, mutate := range mutations {
		t.Run(name, func(t *testing.T) {
			applied := 0
			for seed := range uint64(500) {
				r := rand.New(rand.NewPCG(seed, 1))
				s := randomClean(r)
				invariant, key, ok := mutate(r, s)
				if !ok {
					continue
				}
				applied++
				rep := run(t, s)
				if !blames(rep.Result(invariant), key) {
					var buf bytes.Buffer
					rep.WriteText(&buf, 2)
					t.Fatalf("seed %d: %s did not blame %q\n%s", seed, invariant, key, buf.String())
				}
			}
			if applied < 100 {
				t.Fatalf("mutation applied in only %d of 500 seeds", applied)
			}
			t.Logf("caught in %d/%d seeds where applicable", applied, applied)
		})
	}
}

func blames(r checker.Result, key string) bool {
	if r.Status != checker.Fail {
		return false
	}
	if key == "" {
		return true
	}
	for _, v := range r.Violations {
		if slices.Contains(v.Keys, key) {
			return true
		}
	}
	return false
}
