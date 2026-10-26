package bench

import (
	"testing"
	"time"
)

func TestParseCPUTime(t *testing.T) {
	for in, want := range map[string]time.Duration{
		"0:00.00":   0,
		"0:01.25":   1250 * time.Millisecond,
		"124:03.75": 124*time.Minute + 3750*time.Millisecond,
		"1:02:03.5": time.Hour + 2*time.Minute + 3500*time.Millisecond,
	} {
		got, err := parseCPUTime(in)
		if err != nil || got != want {
			t.Errorf("parseCPUTime(%q) = %v, %v; want %v", in, got, err, want)
		}
	}
	if _, err := parseCPUTime("1:xx.00"); err == nil {
		t.Error("parseCPUTime accepted garbage")
	}
}

func TestNoiseSince(t *testing.T) {
	before := CPUTimes{1: {"/a", time.Second}, 2: {"/b", 0}, 3: {"/gone", time.Hour}}
	after := CPUTimes{
		1: {"/a", 3 * time.Second},   // 2s used
		2: {"/c", time.Second},       // pid reused: counted in full
		4: {"/new", 4 * time.Second}, // started in between: counted in full
	}
	n := after.NoiseSince(before, 2*time.Second)
	if n.Cores != 3.5 || n.Top != "new" || n.TopCores != 2 {
		t.Errorf("got %+v, want 3.5 cores, top new at 2", n)
	}
}
