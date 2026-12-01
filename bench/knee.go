package bench

import (
	"fmt"
	"time"
)

// Knee follows a load curve point by point, from the lowest rate up. The
// knee is the lowest rate outside the rule whose next measured rate is
// outside it too; the last rate measured counts on its own. A point outside
// the rule followed by one inside is a slow point, not the knee: in the
// Phase 5 saga run a single slow repetition at 50/s set redis's knee while
// every rate above it was within the rule. Sustained is the highest rate
// within the rule below the knee.
type Knee struct {
	Knee, Sustained float64
	candidate       float64
	outside         int
}

// Add records the next rate and whether it was within the rule.
func (k *Knee) Add(rate float64, within bool) {
	if within {
		k.outside = 0
		if k.Knee == 0 {
			k.candidate = 0
			k.Sustained = rate
		}
		return
	}
	k.outside++
	if k.Knee != 0 {
		return
	}
	if k.candidate == 0 {
		k.candidate = rate
	}
	if k.outside == 2 {
		k.Knee = k.candidate
	}
}

// Broken reports two rates in a row outside the rule: higher rates only
// queue more timeouts.
func (k *Knee) Broken() bool { return k.outside >= 2 }

// Finish ends the curve: a last rate outside the rule, alone, is the knee.
func (k *Knee) Finish() {
	if k.Knee == 0 && k.candidate != 0 {
		k.Knee = k.candidate
	}
}

// KneeRule states the rule in the words result files record.
func KneeRule(goodput float64, p99 time.Duration) string {
	return fmt.Sprintf("lowest rate where median goodput < %.0f%% of offered or median p99 > %v at it and at the next rate measured (the last rate counts alone)", 100*goodput, p99)
}
