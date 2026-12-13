package readme

import (
	"bytes"
	_ "embed"
	"encoding/json"
	"fmt"
	"path/filepath"
	"regexp"
	"strings"
	"text/template"
	"time"
)

//go:embed README.md.tmpl
var readmeTemplate string

// Files names what Render produces, relative to the repository root.
const (
	ReadmePath   = "README.md"
	PlotPath     = "bench/plots/p99.svg"
	FlashPath    = "bench/plots/flashsale.svg"
	BurstPath    = "bench/plots/sagaburst.svg"
	StrandedPath = "bench/plots/stranded.svg"
	// The GitHub Pages site in docs/ reads the same numbers as the README:
	// DataPath holds them, and the plots are copied beside it.
	DataPath = "docs/data.json"
)

// Render reads results/ under root and returns the README and its plot,
// keyed by path relative to root.
func Render(root string) (map[string][]byte, error) {
	r, err := readResults(root)
	if err != nil {
		return nil, err
	}
	d, err := build(r)
	if err != nil {
		return nil, err
	}
	slo, err := sloP99(d.Sweep.KneeRule)
	if err != nil {
		return nil, err
	}
	plotted := d.Sweep
	plotted.Series = nil
	for _, s := range d.Sweep.Series {
		// naive failed the checker at every rate: its latency is the
		// latency of a wrong answer.
		if s.Strategy != "naive" {
			plotted.Series = append(plotted.Series, s)
		}
	}
	t, err := template.New("README").Funcs(funcs).Option("missingkey=error").Parse(readmeTemplate)
	if err != nil {
		return nil, err
	}
	var out bytes.Buffer
	if err := t.Execute(&out, struct {
		Data
		Plot, FlashPlot, BurstPlot, StrandedPlot string
		SLO                                      time.Duration
	}{d, filepath.ToSlash(PlotPath), FlashPath, BurstPath, StrandedPath, slo}); err != nil {
		return nil, err
	}
	data, err := json.MarshalIndent(d, "", " ")
	if err != nil {
		return nil, err
	}
	files := map[string][]byte{
		ReadmePath:   out.Bytes(),
		PlotPath:     []byte(latencyPlot(plotted, slo)),
		FlashPath:    []byte(flashChart(d.Flash, d.Crowd, d.Stock, d.Window)),
		BurstPath:    []byte(burstChart(d.Burst)),
		StrandedPath: []byte(strandedChart(d.Stranded)),
		DataPath:     append(data, '\n'),
	}
	for _, p := range []string{PlotPath, FlashPath, BurstPath, StrandedPath} {
		files["docs/plots/"+filepath.Base(p)] = files[p]
	}
	return files, nil
}

var p99Rule = regexp.MustCompile(`p99 > (\S+)`)

// sloP99 takes the p99 bound from the knee rule the sweep recorded, so the
// plot's dashed line is the bound the knees were found with.
func sloP99(rule string) (time.Duration, error) {
	m := p99Rule.FindStringSubmatch(rule)
	if m == nil {
		return 0, fmt.Errorf("knee rule %q names no p99 bound", rule)
	}
	return time.ParseDuration(m[1])
}

var funcs = template.FuncMap{
	"ms":    ms,
	"rate":  func(r float64) string { return fmt.Sprintf("%g/s", r) },
	"pct":   func(f float64) string { return fmt.Sprintf("%.1f%%", f) },
	"frac":  func(f float64) string { return fmt.Sprintf("%g%%", 100*f) },
	"times": func(f float64) string { return fmt.Sprintf("%g×", f) },
	"secs": func(d time.Duration) string {
		return fmt.Sprintf("%g s", d.Seconds())
	},
	"cores": func(c float64) string { return fmt.Sprintf("%.2f", c) },
	"ratio": func(f float64) string { return fmt.Sprintf("%.0f×", f) },
	"join":  strings.Join,
	"rates": func(rs []float64) string {
		var parts []string
		for _, r := range rs {
			parts = append(parts, fmt.Sprintf("%g/s", r))
		}
		return strings.Join(parts, ", ")
	},
}
