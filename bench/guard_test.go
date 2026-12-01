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
	g := Guard{AllowNoise: true, power: onMains, free: plenty, slept: func(_, _ time.Time) time.Duration {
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

func onMains(context.Context) (PowerState, error) {
	return PowerState{Source: "Now drawing from 'AC Power'"}, nil
}

func noSleep(_, _ time.Time) time.Duration { return 0 }

// A run started on battery measured the power source as much as the
// system, so the guard refuses it before it starts.
func TestGuardRefusesToStartOnBattery(t *testing.T) {
	t.Setenv(AllowBattery, "")
	for _, p := range []PowerState{
		{Source: "Now drawing from 'Battery Power'"},
		{Source: "Now drawing from 'AC Power'", LowPowerMode: true},
	} {
		g := Guard{AllowNoise: true, slept: noSleep, free: plenty, power: func(context.Context) (PowerState, error) { return p, nil }}
		runs := 0
		_, _, _, err := g.Keep(context.Background(), func(int) (time.Duration, error) {
			runs++
			return 0, nil
		})
		if err == nil || !strings.Contains(err.Error(), AllowBattery) {
			t.Errorf("%+v: err = %v, want a refusal naming %s", p, err, AllowBattery)
		}
		if runs != 0 {
			t.Errorf("%+v: ran %d attempts", p, runs)
		}
	}
}

// Unplugged in the middle of a run, the attempt is repeated.
func TestGuardRepeatsAnAttemptThatLeftMains(t *testing.T) {
	t.Setenv(AllowBattery, "")
	states := []PowerState{
		{Source: "Now drawing from 'AC Power'"},
		{Source: "Now drawing from 'Battery Power'"},
	}
	calls := 0
	g := Guard{AllowNoise: true, slept: noSleep, free: plenty, power: func(context.Context) (PowerState, error) {
		calls++
		if calls == 2 {
			return states[1], nil
		}
		return states[0], nil
	}}
	kept, a, discarded, err := g.Keep(context.Background(), func(int) (time.Duration, error) { return 0, nil })
	if err != nil {
		t.Fatal(err)
	}
	if kept != 1 || !strings.Contains(discarded[0], "power changed") {
		t.Errorf("kept %d, discarded %v", kept, discarded)
	}
	if !a.Power.OnMains() {
		t.Errorf("kept attempt records %+v", a.Power)
	}
}

func TestGuardMeasuresOnBatteryWhenAllowed(t *testing.T) {
	t.Setenv(AllowBattery, "1")
	g := Guard{AllowNoise: true, slept: noSleep, free: plenty, power: func(context.Context) (PowerState, error) {
		return PowerState{Source: "Now drawing from 'Battery Power'"}, nil
	}}
	if _, a, _, err := g.Keep(context.Background(), func(int) (time.Duration, error) { return 0, nil }); err != nil || a.Power.OnMains() {
		t.Errorf("err = %v, power %+v", err, a.Power)
	}
}

func TestParsePower(t *testing.T) {
	batt := "Now drawing from 'AC Power'\n -InternalBattery-0 (id=1)\t99%; charging"
	settings := "System-wide power settings:\nCurrently in use:\n standby              1\n lowpowermode         1\n sleep                1\n"
	p := parsePower(batt, settings)
	if p.Source != "Now drawing from 'AC Power'" || !p.LowPowerMode || p.OnMains() {
		t.Errorf("parsePower = %+v, OnMains %v", p, p.OnMains())
	}
}

func plenty() (uint64, error) { return 100 << 30, nil }

func TestGuardRefusesToStartOnAFullDisk(t *testing.T) {
	g := Guard{AllowNoise: true, slept: noSleep, power: onMains, free: func() (uint64, error) { return 1 << 30, nil }}
	runs := 0
	_, _, _, err := g.Keep(context.Background(), func(int) (time.Duration, error) {
		runs++
		return 0, nil
	})
	if err == nil || !strings.Contains(err.Error(), "GiB free") || runs != 0 {
		t.Errorf("err = %v after %d runs, want a refusal before any", err, runs)
	}
}
