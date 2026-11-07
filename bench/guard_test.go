package bench

import (
	"context"
	"strings"
	"testing"
	"time"
)

// A clock that stands still for the sleep is the whole reason for Slept: no
// lag, no busy host, and a run that measured nothing. The attempt that slept
// must be repeated, whatever else it reports.
func TestGuardRepeatsAnAttemptTheHostSleptThrough(t *testing.T) {
	sleeps := []time.Duration{15 * time.Minute, 0}
	g := Guard{AllowNoise: true, slept: func(_, _ time.Time) time.Duration {
		d := sleeps[0]
		sleeps = sleeps[1:]
		return d
	}}
	runs := 0
	kept, a, discarded, err := g.Keep(context.Background(), func(int) (time.Duration, error) {
		runs++
		return 0, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if kept != 1 || runs != 2 {
		t.Errorf("kept attempt %d after %d runs, want attempt 1 after 2", kept, runs)
	}
	if !strings.Contains(discarded[0], "slept 15m") {
		t.Errorf("attempt 0 discarded for %q", discarded[0])
	}
	if a.Slept != 0 {
		t.Errorf("kept attempt records %v asleep", a.Slept)
	}
}

func TestSleptIsZeroWhenBothClocksAgree(t *testing.T) {
	start := time.Now()
	time.Sleep(10 * time.Millisecond)
	if d := Slept(start, time.Now()); d > time.Second || d < -time.Second {
		t.Errorf("Slept = %v on a machine that did not sleep", d)
	}
}
