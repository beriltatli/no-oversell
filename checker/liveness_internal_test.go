package checker

import (
	"fmt"
	"testing"
	"time"

	"github.com/beriltatli/no-oversell/checker/history"
)

// With 5% of charges answered ambiguously after 2 s, p99 over every
// request is the fault's; over the rest it is the system's.
func TestSplitAmbiguousReportsP99WithoutTheFault(t *testing.T) {
	var ops []history.Op
	var amb []string
	for i := range 100 {
		key := fmt.Sprintf("k%d", i)
		d := 20 * time.Millisecond
		if i%20 == 0 {
			d = 2 * time.Second
			amb = append(amb, key)
		}
		ops = append(ops, history.Op{Key: key, Invoke: 1, Done: 1 + int64(d)})
	}
	var a Answers
	res := boundedLatency(&a, ops, LivenessConfig{LatencyBound: 100 * time.Millisecond})
	splitAmbiguous(&a, ops, amb)
	if res.Status != Fail || a.P99 != 2*time.Second {
		t.Errorf("bounded-latency %s with p99 %v, want FAIL at 2s", res.Status, a.P99)
	}
	if a.AmbiguousPayments != 5 || a.P99WithoutAmbiguous != 20*time.Millisecond || a.P99WithoutAmbiguousUnbounded {
		t.Errorf("ambiguous %d, p99 without %v (unbounded %v), want 5 and 20ms", a.AmbiguousPayments, a.P99WithoutAmbiguous, a.P99WithoutAmbiguousUnbounded)
	}
}

func TestSplitAmbiguousIsSilentWithoutRecords(t *testing.T) {
	var a Answers
	splitAmbiguous(&a, []history.Op{{Key: "k", Invoke: 1, Done: 2}}, nil)
	if a.AmbiguousPayments != 0 || a.P99WithoutAmbiguous != 0 {
		t.Errorf("%+v", a)
	}
}
