package bench

import (
	"slices"
	"time"

	"github.com/beriltatli/no-oversell/checker"
	"github.com/beriltatli/no-oversell/checker/history"
)

// ConfirmedOrders counts the units a run sold, from the final state.
func ConfirmedOrders(s checker.State) int {
	n := 0
	for _, o := range s.Orders {
		if o.Status == checker.Confirmed {
			n++
		}
	}
	return n
}

// LastSale is when the last successful purchase was answered, measured from
// the first arrival: how long a sale lasted for the buyers who got a unit.
func LastSale(ops []history.Op) time.Duration {
	var last int64
	for _, op := range ops {
		if op.Result == history.OK {
			last = max(last, op.Done)
		}
	}
	return time.Duration(last)
}

// Point summarises the operations whose intended send time falls inside
// [From, To). Operations before From are warm-up and excluded.
//
// Latency runs from the intended send time to the completion. A request
// that timed out is included at its timeout, not dropped: dropping the
// slowest requests would be coordinated omission by another route.
type Point struct {
	From      time.Duration `json:"from_ns"`
	To        time.Duration `json:"to_ns"`
	Offered   float64       `json:"offered_per_s"`
	Goodput   float64       `json:"goodput_per_s"` // successful purchases only
	OK        int           `json:"ok"`
	Fail      int           `json:"fail"`
	Unknown   int           `json:"unknown"`
	NoReply   int           `json:"no_completion"`
	P50       time.Duration `json:"p50_ns"`
	P95       time.Duration `json:"p95_ns"`
	P99       time.Duration `json:"p99_ns"`
	Max       time.Duration `json:"max_ns"`
	Latencies int           `json:"latency_samples"`
}

func Measure(ops []history.Op, from, to time.Duration) Point {
	p := Point{From: from, To: to}
	var lat []time.Duration
	for _, op := range ops {
		at := time.Duration(op.Invoke)
		if at < from || at >= to {
			continue
		}
		switch op.Result {
		case history.OK:
			p.OK++
		case history.Fail:
			p.Fail++
		default:
			p.Unknown++
		}
		if op.Done == 0 {
			p.NoReply++
			continue
		}
		lat = append(lat, time.Duration(op.Done-op.Invoke))
	}
	window := (to - from).Seconds()
	p.Offered = float64(p.OK+p.Fail+p.Unknown) / window
	p.Goodput = float64(p.OK) / window
	if len(lat) == 0 {
		return p
	}
	slices.Sort(lat)
	p.Latencies = len(lat)
	p.P50 = lat[len(lat)*50/100]
	p.P95 = lat[len(lat)*95/100]
	p.P99 = lat[len(lat)*99/100]
	p.Max = lat[len(lat)-1]
	return p
}
