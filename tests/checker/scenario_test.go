package checker_test

import (
	"github.com/beriltatli/no-oversell/checker"
	"github.com/beriltatli/no-oversell/checker/history"
)

// scenario builds a history and a final state by hand.
type scenario struct {
	events []history.Event
	state  checker.State
	clock  int64
}

func (s *scenario) op(key string, result history.Type) *scenario {
	s.clock += 1e6
	s.events = append(s.events, history.Event{Key: key, Type: history.Invoke, F: "buy", SKU: "A", T: s.clock, Sent: s.clock})
	if result != "" {
		s.clock += 1e6
		s.events = append(s.events, history.Event{Key: key, Type: result, F: "buy", T: s.clock})
	}
	return s
}

func (s *scenario) order(key string, status checker.OrderStatus, version int64) *scenario {
	s.clock += 1e6
	s.state.Orders = append(s.state.Orders, checker.Order{Key: key, SKU: "A", Status: status, StockVersion: version, CreatedAt: s.clock})
	return s
}

func (s *scenario) charge(key string, amount int64) *scenario {
	s.state.Charges = append(s.state.Charges, checker.Charge{ID: "ch-" + key, Key: key, AmountCents: amount})
	return s
}

func (s *scenario) refund(key string, amount int64) *scenario {
	s.state.Refunds = append(s.state.Refunds, checker.Refund{ID: "rf-" + key, Key: key, AmountCents: amount})
	return s
}

func (s *scenario) stock(initial, available, reserved int) *scenario {
	s.state.SKUs[0].Initial, s.state.SKUs[0].Available, s.state.SKUs[0].Reserved = initial, available, reserved
	return s
}

func (s *scenario) dropOrder(key string) *scenario {
	kept := s.state.Orders[:0]
	for _, o := range s.state.Orders {
		if o.Key != key {
			kept = append(kept, o)
		}
	}
	s.state.Orders = kept
	return s
}

func (s *scenario) dropCharge(key string) *scenario {
	kept := s.state.Charges[:0]
	for _, c := range s.state.Charges {
		if c.Key != key {
			kept = append(kept, c)
		}
	}
	s.state.Charges = kept
	return s
}

func (s *scenario) dropRefund(key string) *scenario {
	kept := s.state.Refunds[:0]
	for _, r := range s.state.Refunds {
		if r.Key != key {
			kept = append(kept, r)
		}
	}
	s.state.Refunds = kept
	return s
}

func (s *scenario) dropOp(key string) *scenario {
	kept := s.events[:0]
	for _, e := range s.events {
		if e.Key != key {
			kept = append(kept, e)
		}
	}
	s.events = kept
	return s
}

func (s *scenario) setStatus(key string, status checker.OrderStatus) *scenario {
	for i := range s.state.Orders {
		if s.state.Orders[i].Key == key {
			s.state.Orders[i].Status = status
		}
	}
	return s
}

// clean is a correct run of four units at 1000 cents each, covering every
// outcome the checker distinguishes:
//
//	k1, k2  ok       confirmed and charged
//	k3      unknown  timed out, but confirmed and charged: happened
//	k4      fail     sold out, no order
//	k5      unknown  no completion recorded, no order: did not happen
//	k6      fail     charged, then compensated and refunded; unit released
//	k7      ok       bought the unit k6 released
//
// Stock versions: k1..k3 install 1..3, k6 installs 4, the release installs
// 5, k7 installs 6.
func clean() *scenario {
	s := &scenario{state: checker.State{
		SKUs:          []checker.SKU{{SKU: "A", PriceCents: 1000}},
		PaymentLedger: true,
		TTLElapsed:    true,
	}}
	s.stock(4, 0, 0)
	s.op("k1", history.OK).order("k1", checker.Confirmed, 1).charge("k1", 1000)
	s.op("k2", history.OK).order("k2", checker.Confirmed, 2).charge("k2", 1000)
	s.op("k3", history.Unknown).order("k3", checker.Confirmed, 3).charge("k3", 1000)
	s.op("k4", history.Fail)
	s.op("k5", "")
	s.op("k6", history.Fail).order("k6", checker.Compensated, 4).charge("k6", 1000).refund("k6", 1000)
	s.op("k7", history.OK).order("k7", checker.Confirmed, 6).charge("k7", 1000)
	return s
}
