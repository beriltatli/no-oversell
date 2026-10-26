package bench

import (
	"testing"
	"time"

	"github.com/beriltatli/no-oversell/checker/history"
)

func TestMeasureKeepsTimeoutsAndDropsWarmup(t *testing.T) {
	ms := int64(time.Millisecond)
	var ops []history.Op
	// Warm-up: one very slow request that must not count.
	ops = append(ops, history.Op{Invoke: 0, Done: 9000 * ms, Result: history.OK})
	// 99 fast successes and one timeout inside the window.
	for i := range 99 {
		at := 1000*ms + int64(i)*10*ms
		ops = append(ops, history.Op{Invoke: at, Done: at + 2*ms, Result: history.OK})
	}
	ops = append(ops, history.Op{Invoke: 1500 * ms, Done: 6500 * ms, Result: history.Unknown})

	p := Measure(ops, time.Second, 2*time.Second)
	if p.OK != 99 || p.Unknown != 1 {
		t.Fatalf("ok=%d unknown=%d, want 99 and 1", p.OK, p.Unknown)
	}
	if p.Max != 5*time.Second {
		t.Fatalf("max = %v; the timed-out request must count at its timeout", p.Max)
	}
	if p.Goodput != 99 {
		t.Fatalf("goodput = %v/s, want 99/s (successes only)", p.Goodput)
	}
	if p.P99 != 5*time.Second {
		t.Fatalf("p99 = %v; with 100 samples the slowest one is p99", p.P99)
	}
}
