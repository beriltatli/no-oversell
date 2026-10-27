// Package crashpoint kills the process at named points in the code, for
// fault injection. A point placed right after a commit and before the reply
// or the publish reproduces the crash the outbox exists for.
package crashpoint

import (
	"fmt"
	"log/slog"
	"math/rand/v2"
	"os"
	"strconv"
	"strings"
)

// ExitCode is what a crashed process exits with, so a restart policy and a
// reader of `docker inspect` can tell an injected crash from a real one.
const ExitCode = 3

// Points maps a point name to the probability that reaching it kills the
// process. The zero value and nil both mean no crashes.
type Points struct {
	probability map[string]float64
}

// Parse reads "name=probability,name=probability".
func Parse(spec string) (*Points, error) {
	p := &Points{probability: map[string]float64{}}
	for _, part := range strings.Split(spec, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		name, value, ok := strings.Cut(part, "=")
		if !ok {
			return nil, fmt.Errorf("crash point %q: want name=probability", part)
		}
		prob, err := strconv.ParseFloat(value, 64)
		if err != nil || prob < 0 || prob > 1 {
			return nil, fmt.Errorf("crash point %q: probability must be in [0, 1]", part)
		}
		p.probability[name] = prob
	}
	return p, nil
}

// Hit exits the process with ExitCode with the probability configured for
// name, logging name and attrs first so a test can find what was in flight.
// It does not return when it crashes: no deferred function runs, no buffer
// is flushed, as in a power cut.
func (p *Points) Hit(name string, attrs ...any) {
	if p == nil {
		return
	}
	if prob := p.probability[name]; prob > 0 && rand.Float64() < prob {
		slog.Warn("crash point hit", append([]any{"point", name}, attrs...)...)
		os.Exit(ExitCode)
	}
}
