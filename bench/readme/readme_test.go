package readme

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

const root = "../.."

// TestReadmeMatchesResults fails when README.md or its plot differs from
// what results/ and the template produce: a number edited by hand, a
// result re-measured without regenerating, or a template change not
// rendered.
func TestReadmeMatchesResults(t *testing.T) {
	files, err := Render(root)
	if err != nil {
		t.Fatal(err)
	}
	for path, want := range files {
		got, err := os.ReadFile(filepath.Join(root, path))
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, want) {
			t.Errorf("%s has drifted from results/: run `make readme`\n%s", path, firstDifference(got, want))
		}
	}
}

func firstDifference(got, want []byte) string {
	g, w := strings.Split(string(got), "\n"), strings.Split(string(want), "\n")
	for i := range max(len(g), len(w)) {
		var gl, wl string
		if i < len(g) {
			gl = g[i]
		}
		if i < len(w) {
			wl = w[i]
		}
		if gl != wl {
			return fmt.Sprintf("line %d:\n  committed: %s\n  generated: %s", i+1, gl, wl)
		}
	}
	return ""
}

// Text the template may state digits in because none of it is a
// measurement: template actions, code, quotations from refs/ (blockquotes),
// the references they cite, and names that contain a digit: percentiles and
// phases.
var (
	fence     = regexp.MustCompile("(?s)```.*?```")
	action    = regexp.MustCompile(`(?s)\{\{.*?\}\}`)
	code      = regexp.MustCompile("`[^`]*`")
	quote     = regexp.MustCompile(`(?m)^>.*$`)
	reference = regexp.MustCompile(`refs/0\d|§[\d.–§]+`)
	name      = regexp.MustCompile(`\bp(50|95|99)\b|\bPhase \d\b`)
	sources   = regexp.MustCompile(`(?s)## References.*`)
	digit     = regexp.MustCompile(`[^\n]*\d[^\n]*`)
)

// TestTemplateStatesNoNumbers keeps every measured number on the page
// traceable to results/: a digit typed into the template's prose would be
// a number no run produced, and the drift test could not catch it going
// stale.
func TestTemplateStatesNoNumbers(t *testing.T) {
	text := readmeTemplate
	for _, re := range []*regexp.Regexp{fence, action, code, quote, sources, reference, name} {
		text = re.ReplaceAllString(text, "")
	}
	for _, line := range digit.FindAllString(text, -1) {
		t.Errorf("template states a number of its own: %q", strings.TrimSpace(line))
	}
}
