package bench

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/beriltatli/no-oversell/inventory"
)

// Provenance is what every result file records about how it was made, so
// a number can be traced to the code and settings that produced it.
type Provenance struct {
	Commit string `json:"commit"`
	// Uncommitted lists the files outside results/ that differed from
	// Commit: the code measured is Commit plus these.
	Uncommitted []string  `json:"uncommitted"`
	Written     time.Time `json:"written"`
	// InventoryEnv is the inventory container's configuration when the
	// file was written (STRATEGY, DECISION_LOG, POOL_MAX_CONNS, ...),
	// without connection strings. A file gathered over several restarts
	// holds the last one; each run records its own strategy.
	InventoryEnv map[string]string `json:"inventory_env"`
	// InventoryImage is when the inventory image was built: an image
	// older than the commit's code was not rebuilt from it.
	InventoryImage string `json:"inventory_image_built"`
	// Retry is the claim retry budget and backoff compiled in at Commit.
	Retry RetryBudget `json:"retry"`
	// Power is what the machine drew from when the file was written.
	Power string `json:"power"`
	// LowPowerMode is whether Low Power Mode was on when the file was
	// written; each repetition records its own power state as well.
	LowPowerMode bool `json:"low_power_mode"`
}

type RetryBudget struct {
	Attempts int           `json:"attempts"`
	Base     time.Duration `json:"backoff_base_ns"`
	Cap      time.Duration `json:"backoff_cap_ns"`
}

func (h *Harness) gatherProvenance() (Provenance, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	r := inventory.DefaultRetry
	p := Provenance{Written: time.Now(), InventoryEnv: map[string]string{},
		Retry: RetryBudget{Attempts: r.Attempts, Base: r.Base, Cap: r.Cap}}
	var err error
	if p.Commit, err = output(ctx, "git", "-C", h.Root, "rev-parse", "HEAD"); err != nil {
		return p, err
	}
	for _, args := range [][]string{{"diff", "--name-only", "HEAD"}, {"ls-files", "--others", "--exclude-standard"}} {
		files, err := output(ctx, "git", append(append([]string{"-C", h.Root}, args...), "--", ".", ":!results")...)
		if err != nil {
			return p, err
		}
		p.Uncommitted = append(p.Uncommitted, strings.Fields(files)...)
	}
	vars, err := output(ctx, "docker", "inspect", "-f", "{{range .Config.Env}}{{println .}}{{end}}", "no-oversell-inventory-1")
	if err != nil {
		return p, err
	}
	for _, line := range strings.Split(vars, "\n") {
		k, v, ok := strings.Cut(line, "=")
		if ok && k != "PATH" && !strings.HasSuffix(k, "_URL") && !strings.Contains(k, "PASSWORD") {
			p.InventoryEnv[k] = v
		}
	}
	image, err := output(ctx, "docker", "inspect", "-f", "{{.Image}}", "no-oversell-inventory-1")
	if err != nil {
		return p, err
	}
	p.InventoryImage, err = output(ctx, "docker", "image", "inspect", "-f", "{{.Created}}", image)
	if err != nil {
		return p, err
	}
	power, err := ReadPower(ctx)
	if err != nil {
		return p, err
	}
	p.Power, p.LowPowerMode = power.Source, power.LowPowerMode
	return p, nil
}

// withProvenance puts p first in the JSON object v marshals to, keeping
// the order of v's own fields.
func withProvenance(v any, p Provenance) ([]byte, error) {
	body, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	body = bytes.TrimSpace(body)
	if len(body) < 2 || body[0] != '{' {
		return nil, errors.New("a result must be a JSON object to carry its provenance")
	}
	prov, err := json.Marshal(p)
	if err != nil {
		return nil, err
	}
	out := append([]byte(`{"provenance":`), prov...)
	if rest := bytes.TrimSpace(body[1:]); rest[0] != '}' {
		out = append(out, ',')
	}
	out = append(out, body[1:]...)
	var indented bytes.Buffer
	if err := json.Indent(&indented, out, "", "  "); err != nil {
		return nil, err
	}
	return indented.Bytes(), nil
}

// RewriteResults names the earlier phases whose result files a run may
// replace, comma-separated ("phase2,phase3") or "all". Without it, once a
// later phase directory exists, a file already under an earlier one is
// not overwritten: a Phase 6 run of one Phase 2 subtest once replaced
// phase2/correctness.json, five strategies, with the one strategy it ran.
const RewriteResults = "REWRITE_RESULTS"

// ErrEarlierPhase is the refusal to overwrite a result of an earlier
// phase. A test that measured correctly and only could not save its file
// has still passed: it logs the refusal rather than failing.
var ErrEarlierPhase = errors.New("not overwriting it")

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
	return fmt.Errorf("results/%s belongs to %s and the current phase is phase%d: %w; set %s=%s to re-measure it on purpose",
		name, dir, latest, ErrEarlierPhase, RewriteResults, dir)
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
