package bench

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

// RewriteResults names the earlier phases whose result files a run may
// replace, comma-separated ("phase2,phase3") or "all". Without it, once a
// later phase directory exists, a file already under an earlier one is
// not overwritten: a Phase 6 run of one Phase 2 subtest once replaced
// phase2/correctness.json, five strategies, with the one strategy it ran.
const RewriteResults = "REWRITE_RESULTS"

var phaseDir = regexp.MustCompile(`^phase(\d+)$`)

// checkPhase refuses to overwrite results/<name> if it lies in a phase
// directory older than the newest one and allow does not name that phase.
func checkPhase(results, name, allow string) error {
	dir, _, _ := strings.Cut(filepath.ToSlash(filepath.Clean(name)), "/")
	m := phaseDir.FindStringSubmatch(dir)
	if m == nil {
		return nil
	}
	if _, err := os.Stat(filepath.Join(results, name)); err != nil {
		return nil
	}
	phase, _ := strconv.Atoi(m[1])
	latest, err := latestPhase(results)
	if err != nil {
		return err
	}
	allowed := strings.Split(allow, ",")
	if phase >= latest || slices.Contains(allowed, "all") || slices.Contains(allowed, dir) {
		return nil
	}
	return fmt.Errorf("results/%s belongs to %s and the current phase is phase%d: not overwriting it; set %s=%s to re-measure it on purpose",
		name, dir, latest, RewriteResults, dir)
}

func latestPhase(results string) (int, error) {
	entries, err := os.ReadDir(results)
	if err != nil {
		return 0, err
	}
	latest := 0
	for _, e := range entries {
		if m := phaseDir.FindStringSubmatch(e.Name()); m != nil && e.IsDir() {
			n, _ := strconv.Atoi(m[1])
			latest = max(latest, n)
		}
	}
	return latest, nil
}
