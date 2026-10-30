package bench

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// A later phase must not replace an earlier phase's result file unless the
// run says it re-measures that phase.
func TestWriteResultKeepsEarlierPhases(t *testing.T) {
	root := t.TempDir()
	for _, dir := range []string{"phase2", "phase6"} {
		if err := os.MkdirAll(filepath.Join(root, "results", dir), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	old := filepath.Join(root, "results", "phase2", "correctness.json")
	if err := os.WriteFile(old, []byte("five strategies\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	h := &Harness{Root: root}

	t.Setenv(RewriteResults, "")
	err := h.WriteResult("phase2/correctness.json", "one strategy")
	if err == nil || !strings.Contains(err.Error(), RewriteResults+"=phase2") {
		t.Fatalf("overwriting phase2 from phase6: err = %v, want a refusal naming %s=phase2", err, RewriteResults)
	}
	if b, _ := os.ReadFile(old); string(b) != "five strategies\n" {
		t.Fatalf("refused write still changed the file: %q", b)
	}
	for _, name := range []string{"phase6/correctness.json", "phase2/new.json", "runs/x/history.json"} {
		if err := h.WriteResult(name, "ok"); err != nil {
			t.Errorf("WriteResult(%s): %v", name, err)
		}
	}

	for _, allow := range []string{"phase2", "phase3,phase2", "all"} {
		t.Setenv(RewriteResults, allow)
		if err := h.WriteResult("phase2/correctness.json", "re-measured"); err != nil {
			t.Errorf("%s=%s: %v", RewriteResults, allow, err)
		}
	}
	t.Setenv(RewriteResults, "phase3")
	if err := h.WriteResult("phase2/correctness.json", "x"); err == nil {
		t.Errorf("%s=phase3 let phase2 be overwritten", RewriteResults)
	}
}

// Files gathered over subtests must hold every subtest's runs: a file with
// fewer strategies is what a filtered or failed run leaves behind.
func TestResultFilesAreComplete(t *testing.T) {
	for _, c := range []struct {
		file       string
		strategies []string
		runs       int // per strategy; 0 when each holds one run, not a list
	}{
		{"phase2/correctness.json", []string{"naive-serializable", "pessimistic", "optimistic", "redis", "buckets"}, 3},
		{"phase3/saga_strategies.json", []string{"naive", "naive-serializable", "pessimistic", "optimistic", "redis", "buckets"}, 0},
	} {
		b, err := os.ReadFile(filepath.Join("..", "results", c.file))
		if err != nil {
			t.Fatal(err)
		}
		var f struct {
			Runs map[string]json.RawMessage `json:"runs"`
		}
		if err := json.Unmarshal(b, &f); err != nil {
			t.Fatalf("%s: %v", c.file, err)
		}
		for _, s := range c.strategies {
			raw, ok := f.Runs[s]
			if !ok {
				t.Errorf("%s has no %s runs", c.file, s)
				continue
			}
			if c.runs == 0 {
				continue
			}
			var runs []json.RawMessage
			if err := json.Unmarshal(raw, &runs); err != nil || len(runs) != c.runs {
				t.Errorf("%s: %s has %d runs, want %d (%v)", c.file, s, len(runs), c.runs, err)
			}
		}
		if len(f.Runs) != len(c.strategies) {
			t.Errorf("%s has %d strategies, want %d", c.file, len(f.Runs), len(c.strategies))
		}
	}
}
