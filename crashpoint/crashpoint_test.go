package crashpoint

import (
	"os"
	"os/exec"
	"testing"
)

func TestParseRejectsMalformedPoints(t *testing.T) {
	for _, spec := range []string{"a", "a=2", "a=-0.1", "a=#0", "a=#x"} {
		if _, err := Parse(spec); err == nil {
			t.Errorf("Parse(%q) accepted it", spec)
		}
	}
}

// The crash ends the process, so it is observed from a child running this
// same test binary.
func TestNthArrivalCrashesAndNoEarlierOne(t *testing.T) {
	if n := os.Getenv("CRASHPOINT_ARRIVALS"); n != "" {
		p, err := Parse("point=#3")
		if err != nil {
			t.Fatal(err)
		}
		arrivals := map[string]int{"2": 2, "3": 3}[n]
		for range arrivals {
			p.Hit("point")
		}
		return
	}
	for arrivals, want := range map[string]int{"2": 0, "3": ExitCode} {
		cmd := exec.Command(os.Args[0], "-test.run=^TestNthArrivalCrashesAndNoEarlierOne$")
		cmd.Env = append(os.Environ(), "CRASHPOINT_ARRIVALS="+arrivals)
		err := cmd.Run()
		got := 0
		if exit, ok := err.(*exec.ExitError); ok {
			got = exit.ExitCode()
		} else if err != nil {
			t.Fatal(err)
		}
		if got != want {
			t.Errorf("%s arrivals at point=#3: exit code %d, want %d", arrivals, got, want)
		}
	}
}
