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
// measurement: code, quotations from refs/ (blockquotes that cite one),
// the references they cite, names that contain a digit (percentiles and
// phases), and template actions, which print results but may not hold a
// number of their own.
var (
	fence     = regexp.MustCompile("(?s)```.*?```")
	action    = regexp.MustCompile(`(?s)\{\{.*?\}\}`)
	code      = regexp.MustCompile("`[^`]*`")
	quote     = regexp.MustCompile(`(?m)^>.*\(refs/0\d.*$`)
	reference = regexp.MustCompile(`refs/0\d|§[\d.–§]+`)
	name      = regexp.MustCompile(`\bp(50|95|99)\b|\bPhase \d\b`)
	// A link's target is a path or an address, never a measurement.
	target  = regexp.MustCompile(`\]\([^)\s]*\)`)
	sources = regexp.MustCompile(`(?s)## References.*`)

	// \p{N} is every numeral Unicode knows: ASCII and fullwidth digits,
	// superscripts, fractions such as ½. A per-cent sign states a number
	// whichever side its digits are on, and so do spelled-out quantities.
	numeral  = regexp.MustCompile(`[^\n]*(\p{N}|[%‰])[^\n]*`)
	spelled  = regexp.MustCompile(`(?i)[^\n]*\b(percent|per cent|dozen|hundred|thousand|million|billion|(twen|thir|for|fif|six|seven|eigh|nine)ty)\b[^\n]*`)
	str      = regexp.MustCompile(`"(\\.|[^"\\])*"`)
	ident    = regexp.MustCompile(`[.$]?[\pL_][\pL\pN_]*(\.[\pL_][\pL\pN_]*)*`)
	number   = regexp.MustCompile(`\p{N}+`)
	measured = regexp.MustCompile(`\p{N}[\p{N},.]*\s*(%|‰|×|/s\b|ms\b|µs\b|s\b|k\b)|%\s*\p{N}|^[\p{N}.,\s]+$`)
)

// literalNumbers returns every place the template states a number of its
// own: a measured number typed in by hand, which the drift test cannot
// catch going stale because the render copies it faithfully.
func literalNumbers(tmpl string) []string {
	var found []string
	tmpl = sources.ReplaceAllString(tmpl, "")
	tmpl = fence.ReplaceAllString(tmpl, "")
	tmpl = action.ReplaceAllStringFunc(tmpl, func(a string) string {
		for _, s := range str.FindAllString(a, -1) {
			if numeral.MatchString(s) {
				found = append(found, "string literal in "+a)
			}
		}
		// What is left of an action once names are gone is functions'
		// arguments; only the zero of a comparison or an index may be one.
		for _, n := range number.FindAllString(ident.ReplaceAllString(str.ReplaceAllString(a, ""), ""), -1) {
			if n != "0" {
				found = append(found, "number literal in "+a)
			}
		}
		return ""
	})
	tmpl = code.ReplaceAllStringFunc(tmpl, func(c string) string {
		if measured.MatchString(strings.Trim(c, "`")) {
			found = append(found, "measurement in code "+c)
		}
		return ""
	})
	for _, re := range []*regexp.Regexp{quote, reference, name, target} {
		tmpl = re.ReplaceAllString(tmpl, "")
	}
	for _, re := range []*regexp.Regexp{numeral, spelled} {
		for _, line := range re.FindAllString(tmpl, -1) {
			found = append(found, strings.TrimSpace(line))
		}
	}
	return found
}

// TestTemplateStatesNoNumbers keeps every measured number on the page
// traceable to results/: a number typed into the template would be one no
// run produced, and the drift test could not catch it going stale.
func TestTemplateStatesNoNumbers(t *testing.T) {
	for _, n := range literalNumbers(readmeTemplate) {
		t.Errorf("template states a number of its own: %q", n)
	}
}

// TestLiteralNumbersAreCaught writes each way of stating a number by hand
// into the real template and requires the check to find it, and each
// legitimate use of a digit and requires it not to. The template passes
// on its own, so whatever is found is the injection.
func TestLiteralNumbersAreCaught(t *testing.T) {
	const at = "## Run it\n"
	if !strings.Contains(readmeTemplate, at) {
		t.Fatalf("template has no %q to inject at", at)
	}
	inject := func(text string) []string {
		return literalNumbers(strings.Replace(readmeTemplate, at, at+"\n"+text+"\n", 1))
	}
	for _, text := range []string{
		"SERIALIZABLE aborted 69% of attempts.",
		"SERIALIZABLE aborted %69 of attempts.",
		"SERIALIZABLE aborted 69.3 % of attempts.",
		"It held 2000/s.",
		"Its p99 was 12.5 ms.",
		"It sold 1,000 units.",
		"It sold 3.5k units.",
		"It was 4× faster.",
		"It held ２０００/s.",
		"Half the stock, ½, sold.",
		"Sixty-nine percent were aborted.",
		"A hundred buyers timed out.",
		"It held `2000/s`.",
		"Retries were `69%`.",
		"It sold `1,000`.",
		`It held {{"2000/s"}}.`,
		"Retries were {{pct 69.3}}.",
		"It held {{rate 2000}}.",
		"> 69% aborted, said nobody.",
	} {
		if len(inject(text)) == 0 {
			t.Errorf("not caught: %q", text)
		}
	}
	for _, text := range []string{
		"Retries were {{pct .Serializable.Rate}} at p99 {{ms .P99}}.",
		"{{if eq .Chaos.CorrectViolations 0}}none{{end}} {{index .Stranded.Demands 0}}",
		"See refs/01 §4.2.5 and `results/phase2/correctness.json`, from Phase 5.",
		"```sh\nmake check   # 30 minutes\n```",
		"> Twelve applications had 22 vulnerabilities. (refs/01 §4.2)",
		"Watch the [video](docs/media/no-oversell.mp4).",
	} {
		if found := inject(text); len(found) > 0 {
			t.Errorf("legitimate %q reported: %q", text, found)
		}
	}
}
