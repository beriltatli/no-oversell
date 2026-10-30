package bench

import (
	"bufio"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func obj(v string) map[string]any { return map[string]any{"v": v} }

func fakeProvenance() (Provenance, error) {
	return Provenance{
		Commit: "0123abc", Written: time.Date(2026, 10, 30, 12, 0, 0, 0, time.UTC),
		InventoryEnv:   map[string]string{"STRATEGY": "optimistic", "DECISION_LOG": "sync"},
		InventoryImage: "2026-10-30T11:00:00Z",
		Retry:          RetryBudget{Attempts: 10, Base: time.Millisecond, Cap: 50 * time.Millisecond},
	}, nil
}

// Every file WriteResult writes starts with its provenance, and the
// result's own fields keep their order after it.
func TestWriteResultRecordsProvenance(t *testing.T) {
	root := t.TempDir()
	h := &Harness{Root: root, provenance: fakeProvenance}
	type result struct {
		Zeta  int `json:"zeta"`
		Alpha int `json:"alpha"`
	}
	if err := h.WriteResult("phase1/x.json", result{1, 2}); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(filepath.Join(root, "results", "phase1", "x.json"))
	if err != nil {
		t.Fatal(err)
	}
	if p, z, a := strings.Index(string(b), `"provenance"`), strings.Index(string(b), `"zeta"`), strings.Index(string(b), `"alpha"`); !(p >= 0 && p < z && z < a) {
		t.Errorf("want provenance, zeta, alpha in that order:\n%s", b)
	}
	var f struct {
		Provenance Provenance `json:"provenance"`
	}
	if err := json.Unmarshal(b, &f); err != nil {
		t.Fatal(err)
	}
	want, _ := fakeProvenance()
	if got := f.Provenance; got.Commit != want.Commit || !got.Written.Equal(want.Written) || got.Retry != want.Retry ||
		got.InventoryEnv["DECISION_LOG"] != "sync" || got.InventoryImage != want.InventoryImage {
		t.Errorf("provenance = %+v, want %+v", got, want)
	}
	if err := h.WriteResult("phase1/empty.json", struct{}{}); err != nil {
		t.Errorf("empty object: %v", err)
	}
	if err := h.WriteResult("phase1/y.json", []int{1}); err == nil {
		t.Error("a result that is not an object was written without provenance")
	}
}

// Every result file carries its provenance, or is listed in
// results/no-provenance.txt as written before there was any. A listed
// file that has provenance by now must leave the list.
func TestResultFilesCarryProvenance(t *testing.T) {
	results := filepath.Join("..", "results")
	listed := map[string]bool{}
	f, err := os.Open(filepath.Join(results, "no-provenance.txt"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		if line := strings.TrimSpace(sc.Text()); line != "" && !strings.HasPrefix(line, "#") {
			name, _, _ := strings.Cut(line, " ")
			listed[name] = true
		}
	}
	seen := map[string]bool{}
	err = filepath.WalkDir(results, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(results, path)
		if d.IsDir() && rel == "runs" {
			return filepath.SkipDir
		}
		if d.IsDir() || filepath.Ext(path) != ".json" {
			return nil
		}
		rel = filepath.ToSlash(rel)
		seen[rel] = true
		b, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		var v struct {
			Provenance *Provenance `json:"provenance"`
		}
		if err := json.Unmarshal(b, &v); err != nil {
			t.Errorf("%s: %v", rel, err)
			return nil
		}
		p := v.Provenance
		switch {
		case p == nil && !listed[rel]:
			t.Errorf("%s has no provenance and is not in results/no-provenance.txt", rel)
		case p != nil && listed[rel]:
			t.Errorf("%s has provenance now: remove it from results/no-provenance.txt", rel)
		case p != nil && (p.Commit == "" || p.Written.IsZero() || p.Retry.Attempts == 0 || len(p.InventoryEnv) == 0):
			t.Errorf("%s: incomplete provenance %+v", rel, *p)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	for name := range listed {
		if !seen[name] {
			t.Errorf("results/no-provenance.txt lists %s, which does not exist", name)
		}
	}
}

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
	h := &Harness{Root: root, provenance: fakeProvenance}

	t.Setenv(RewriteResults, "")
	err := h.WriteResult("phase2/correctness.json", obj("one strategy"))
	if err == nil || !strings.Contains(err.Error(), RewriteResults+"=phase2") {
		t.Fatalf("overwriting phase2 from phase6: err = %v, want a refusal naming %s=phase2", err, RewriteResults)
	}
	if b, _ := os.ReadFile(old); string(b) != "five strategies\n" {
		t.Fatalf("refused write still changed the file: %q", b)
	}
	for _, name := range []string{"phase6/correctness.json", "phase2/new.json", "runs/x/history.json"} {
		if err := h.WriteResult(name, obj("ok")); err != nil {
			t.Errorf("WriteResult(%s): %v", name, err)
		}
	}

	for _, allow := range []string{"phase2", "phase3,phase2", "all"} {
		t.Setenv(RewriteResults, allow)
		if err := h.WriteResult("phase2/correctness.json", obj("re-measured")); err != nil {
			t.Errorf("%s=%s: %v", RewriteResults, allow, err)
		}
	}
	t.Setenv(RewriteResults, "phase3")
	if err := h.WriteResult("phase2/correctness.json", obj("x")); err == nil {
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
