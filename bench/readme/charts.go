package readme

import (
	"fmt"
	"math"
	"slices"
	"strings"
	"time"
)

// The charts besides the sweep plot share one look with it: the same inks
// and greys, one hue per series, light and dark modes from the same file.
const chartStyle = `<style>
.ink{fill:#0b0b0b}.ink2{fill:#52514e}.mute{fill:#898781}
.grid{stroke:#e1e0d9;stroke-width:1}.axis{stroke:#c3c2b7;stroke-width:1}
.ref{stroke:#898781;stroke-width:1;stroke-dasharray:4 3}
.s0{stroke:#2a78d6;fill:#2a78d6}.s1{stroke:#e07b28;fill:#e07b28}.s2{stroke:#1f9e89;fill:#1f9e89}
.bar{stroke-width:7;stroke-linecap:round;stroke-opacity:.35}polyline.line{fill:none;stroke-width:2}
.dot{stroke:#fcfcfb;stroke-width:1}
text{font-family:system-ui,-apple-system,"Segoe UI",sans-serif;font-variant-numeric:tabular-nums}
@media (prefers-color-scheme: dark){
.ink{fill:#f0efec}.ink2{fill:#c3c2b7}
.grid{stroke:#2c2c2a}.axis{stroke:#383835}
.s0{stroke:#3987e5;fill:#3987e5}.s1{stroke:#f08c3c;fill:#f08c3c}.s2{stroke:#2bb39c;fill:#2bb39c}
.dot{stroke:#1a1a19}}
</style>
`

// rangeSeries is one measurement of one strategy: every repetition is a
// dot, and a faint bar spans them, so the spread between runs is visible.
type rangeSeries struct {
	Name   string
	Values []float64
}

type rangeRow struct {
	Label  string
	Series []rangeSeries
	// Note is written after the row's last dot.
	Note string
}

type rangeChart struct {
	Title, Desc, Axis string
	Rows              []rangeRow
	XMax              float64
	Ticks             []float64
	Tick              func(float64) string
	// Ref draws a dashed line, labelled RefLabel, when above zero.
	Ref      float64
	RefLabel string
}

func (c rangeChart) svg() string {
	const (
		width, labelW, padR = 760, 150, 24
		padT, rowGap, lane  = 34, 10, 16
	)
	series := 0
	for _, r := range c.Rows {
		series = max(series, len(r.Series))
	}
	rowH := series*lane + rowGap
	plotH := len(c.Rows) * rowH
	height := padT + plotH + 44
	px := func(v float64) float64 {
		return labelW + v/c.XMax*float64(width-labelW-padR)
	}

	var b strings.Builder
	fmt.Fprintf(&b, `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 %d %d" width="%d" height="%d" role="img" aria-labelledby="t d">`+"\n", width, height, width, height)
	fmt.Fprintf(&b, `<title id="t">%s</title>`+"\n<desc id=\"d\">%s</desc>\n", c.Title, c.Desc)
	b.WriteString(chartStyle)
	fmt.Fprintf(&b, `<text class="ink" x="0" y="16" font-size="13" font-weight="600">%s</text>`+"\n", c.Title)
	bottom := float64(padT + plotH)
	for _, t := range c.Ticks {
		x := px(t)
		fmt.Fprintf(&b, `<line class="grid" x1="%.1f" x2="%.1f" y1="%d" y2="%.1f"/>`+"\n", x, x, padT, bottom)
		fmt.Fprintf(&b, `<text class="mute" x="%.1f" y="%.1f" font-size="10" text-anchor="middle">%s</text>`+"\n", x, bottom+14, c.Tick(t))
	}
	if c.Ref > 0 {
		x := px(c.Ref)
		fmt.Fprintf(&b, `<line class="ref" x1="%.1f" x2="%.1f" y1="%d" y2="%.1f"/>`+"\n", x, x, padT-6, bottom)
		fmt.Fprintf(&b, `<text class="ink2" x="%.1f" y="%d" font-size="10" text-anchor="end">%s</text>`+"\n", x-4, padT-8, c.RefLabel)
	}
	for i, r := range c.Rows {
		top := padT + i*rowH + rowGap/2
		mid := float64(top) + float64(len(r.Series)*lane)/2
		fmt.Fprintf(&b, `<text class="ink" x="%d" y="%.1f" font-size="12" text-anchor="end">%s</text>`+"\n", labelW-10, mid+4, r.Label)
		for j, se := range r.Series {
			y := float64(top) + float64(j*lane) + lane/2
			lo, hi := slices.Min(se.Values), slices.Max(se.Values)
			fmt.Fprintf(&b, `<line class="s%d bar" x1="%.1f" x2="%.1f" y1="%.1f" y2="%.1f"/>`+"\n", j, px(lo), px(hi), y, y)
			for _, v := range se.Values {
				fmt.Fprintf(&b, `<circle class="s%d dot" cx="%.1f" cy="%.1f" r="4"><title>%s, %s: %s</title></circle>`+"\n", j, px(v), y, r.Label, se.Name, c.Tick(v))
			}
		}
		if r.Note != "" {
			var hi float64
			for _, se := range r.Series {
				hi = max(hi, slices.Max(se.Values))
			}
			fmt.Fprintf(&b, `<text class="ink2" x="%.1f" y="%.1f" font-size="11">%s</text>`+"\n", px(hi)+12, mid+4, r.Note)
		}
	}
	fmt.Fprintf(&b, `<line class="axis" x1="%d" x2="%d" y1="%.1f" y2="%.1f"/>`+"\n", labelW, width-padR, bottom, bottom)
	legend := fmt.Sprintf(`<text class="ink2" x="%d" y="%d" font-size="11">%s`, labelW, height-6, c.Axis)
	if series > 1 {
		for j, se := range c.Rows[0].Series {
			legend += fmt.Sprintf(`  ·  <tspan class="s%d" font-weight="600">●</tspan> %s`, j, se.Name)
		}
	}
	b.WriteString(legend + "</text>\n</svg>\n")
	return b.String()
}

// flashChart draws p99 of every flash-sale burst per strategy, with the
// client's timeout, since a buyer left without an answer waits that long.
func flashChart(f FlashSummary, crowd, stock int, window time.Duration) string {
	var rows []rangeRow
	var top float64
	for _, r := range f.Rows {
		row := rangeRow{Label: r.Strategy, Series: []rangeSeries{{Name: "p99", Values: r.P99s}}}
		if r.UnknownMax > 0 {
			row.Note = fmt.Sprintf("up to %d unanswered", r.UnknownMax)
		}
		rows = append(rows, row)
		top = max(top, slices.Max(r.P99s))
	}
	step := 1000.0
	xMax := math.Ceil(top/step)*step + 2*step // room for the notes
	var ticks []float64
	for t := 0.0; t <= xMax; t += step {
		ticks = append(ticks, t)
	}
	return rangeChart{
		Title: fmt.Sprintf("Flash sale: %d buyers within %g s for %d units, p99 of each burst", crowd, window.Seconds(), stock),
		Desc:  "One dot per repetition; the bar spans the repetitions. Ordered by the most buyers left without an answer in any burst.",
		Axis:  "p99 latency from intended send time  ·  one dot per burst, fewest unanswered buyers at the top",
		Rows:  rows, XMax: xMax, Ticks: ticks, Tick: func(v float64) string {
			if v == 0 {
				return "0"
			}
			return msTick(v)
		},
	}.svg()
}

// burstChart draws the buyers left without an answer in each saga burst,
// without and with the sold-out gate.
func burstChart(s BurstSummary) string {
	var rows []rangeRow
	for _, r := range s.Rows {
		rows = append(rows, rangeRow{Label: r.Strategy, Series: []rangeSeries{
			{Name: "no gate", Values: r.Without.Unknowns},
			{Name: "sold-out gate", Values: r.With.Unknowns},
		}})
	}
	xMax := float64(s.Crowd)
	var ticks []float64
	for t := 0.0; t <= xMax; t += xMax / 5 {
		ticks = append(ticks, t)
	}
	return rangeChart{
		Title: fmt.Sprintf("Through the saga: %d buyers within %g s for %d units, buyers left without an answer", s.Crowd, s.Window.Seconds(), s.Initial),
		Desc:  "One dot per repetition, without the gate and with it.",
		Axis:  "buyers left without an answer, per burst",
		Rows:  rows, XMax: xMax, Ticks: ticks, Tick: countTick,
	}.svg()
}

// strandedChart draws the share of "sold out" answers given while units
// remained in another bucket, against the bucket count, one line per demand.
func strandedChart(s StrandedSummary) string {
	const (
		width, height = 760, 300
		padL, padR    = 56, 24
		padT, padB    = 34, 50
	)
	px := func(i int) float64 {
		return padL + float64(i)/float64(len(s.Rows)-1)*float64(width-padL-padR)
	}
	py := func(share float64) float64 {
		return padT + (100-share)/100*float64(height-padT-padB)
	}
	var b strings.Builder
	fmt.Fprintf(&b, `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 %d %d" width="%d" height="%d" role="img" aria-labelledby="t d">`+"\n", width, height, width, height)
	title := fmt.Sprintf("Stranded stock in buckets: %d units, buyers at %g/s", s.Initial, s.Rate)
	fmt.Fprintf(&b, `<title id="t">%s</title>`+"\n<desc id=\"d\">Median share, over %d repetitions, of sold-out answers given while units remained in another bucket, by bucket count and demand.</desc>\n", title, s.Reps)
	b.WriteString(chartStyle)
	fmt.Fprintf(&b, `<text class="ink" x="0" y="16" font-size="13" font-weight="600">%s</text>`+"\n", title)
	bottom := py(0)
	for _, v := range []float64{0, 25, 50, 75, 100} {
		y := py(v)
		fmt.Fprintf(&b, `<line class="grid" x1="%d" x2="%d" y1="%.1f" y2="%.1f"/>`+"\n", padL, width-padR, y, y)
		fmt.Fprintf(&b, `<text class="mute" x="%d" y="%.1f" font-size="10" text-anchor="end">%g%%</text>`+"\n", padL-6, y+3, v)
	}
	for i, r := range s.Rows {
		fmt.Fprintf(&b, `<text class="mute" x="%.1f" y="%.1f" font-size="10" text-anchor="middle">N=%d</text>`+"\n", px(i), bottom+14, r.Buckets)
	}
	fmt.Fprintf(&b, `<line class="axis" x1="%d" x2="%d" y1="%.1f" y2="%.1f"/>`+"\n", padL, width-padR, bottom, bottom)
	for j, demand := range s.Demands {
		var pts []string
		for i, r := range s.Rows {
			pts = append(pts, fmt.Sprintf("%.1f,%.1f", px(i), py(r.Cells[j].Share)))
		}
		fmt.Fprintf(&b, `<polyline class="s%d line" points="%s"/>`+"\n", j%3, strings.Join(pts, " "))
		for i, r := range s.Rows {
			c := r.Cells[j]
			fmt.Fprintf(&b, `<circle class="s%d dot" cx="%.1f" cy="%.1f" r="4"><title>N=%d, demand %g×: %d stranded answers, %.1f%% of sold-out answers</title></circle>`+"\n",
				j%3, px(i), py(c.Share), r.Buckets, demand, c.Answers, c.Share)
		}
	}
	legend := fmt.Sprintf(`<text class="ink2" x="%d" y="%d" font-size="11">share of sold-out answers given while another bucket had stock (median)`, padL, height-6)
	for j, demand := range s.Demands {
		legend += fmt.Sprintf(`  ·  <tspan class="s%d" font-weight="600">●</tspan> demand %g×`, j%3, demand)
	}
	b.WriteString(legend + "</text>\n</svg>\n")
	return b.String()
}

func countTick(v float64) string {
	if v >= 1000 {
		return fmt.Sprintf("%gk", v/1000)
	}
	return fmt.Sprintf("%g", v)
}
