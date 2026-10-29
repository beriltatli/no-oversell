package readme

import (
	"fmt"
	"math"
	"slices"
	"strings"
	"time"
)

// The plot is small multiples, one panel per strategy, rather than one
// panel of six lines: the curves cross and overlap near the knee, and a
// panel each lets every strategy keep one hue while the others stay grey
// behind it for comparison. Both axes are logarithmic: the rates double
// and p99 spans three orders of magnitude between healthy and collapsed.
const (
	panelW, panelH = 300, 190
	padL, padR     = 46, 12
	padT, padB     = 30, 34
	cols           = 3
	gapX, gapY     = 18, 22
)

func latencyPlot(s SweepSummary, slo time.Duration) string {
	rows := (len(s.Series) + cols - 1) / cols
	width := cols*panelW + (cols-1)*gapX
	height := rows*panelH + (rows-1)*gapY + 28

	var rates []float64
	for _, se := range s.Series {
		for _, p := range se.Points {
			if !slices.Contains(rates, p.Rate) {
				rates = append(rates, p.Rate)
			}
		}
	}
	slices.Sort(rates)
	xMin, xMax := rates[0], rates[len(rates)-1]
	yMin, yMax := 1.0, 10000.0 // ms; every p99 measured lies inside

	var b strings.Builder
	fmt.Fprintf(&b, `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 %d %d" width="%d" height="%d" role="img" aria-labelledby="t d">`+"\n", width, height, width, height)
	fmt.Fprintf(&b, `<title id="t">p99 latency against open-loop arrival rate, one panel per inventory strategy</title>`+"\n")
	fmt.Fprintf(&b, `<desc id="d">Median p99 of %d repetitions per rate; dashed line at the %s p99 bound of the knee rule. Grey lines are the other strategies.</desc>`+"\n", s.Repetitions, msTick(msf(slo)))
	b.WriteString(`<style>
.ink{fill:#0b0b0b}.ink2{fill:#52514e}.mute{fill:#898781}
.grid{stroke:#e1e0d9;stroke-width:1}.axis{stroke:#c3c2b7;stroke-width:1}
.slo{stroke:#898781;stroke-width:1;stroke-dasharray:4 3}
.ctx{stroke:#c3c2b7;stroke-width:1.5;fill:none}
.ser{stroke:#2a78d6;stroke-width:2;fill:none}.dot{fill:#2a78d6;stroke:#fcfcfb;stroke-width:1}
.bad{fill:#fcfcfb;stroke:#2a78d6;stroke-width:2.5}
text{font-family:system-ui,-apple-system,"Segoe UI",sans-serif;font-variant-numeric:tabular-nums}
@media (prefers-color-scheme: dark){
.ink{fill:#f0efec}.ink2{fill:#c3c2b7}
.grid{stroke:#2c2c2a}.axis{stroke:#383835}.ctx{stroke:#4a4a46}
.ser{stroke:#3987e5}.dot{fill:#3987e5;stroke:#1a1a19}.bad{fill:#1a1a19;stroke:#3987e5}}
</style>
`)
	for i, se := range s.Series {
		ox := (i % cols) * (panelW + gapX)
		oy := (i / cols) * (panelH + gapY)
		px := func(rate float64) float64 {
			return float64(ox+padL) + (math.Log(rate)-math.Log(xMin))/(math.Log(xMax)-math.Log(xMin))*float64(panelW-padL-padR)
		}
		py := func(d time.Duration) float64 {
			v := min(max(msf(d), yMin), yMax)
			return float64(oy+padT) + (math.Log(yMax)-math.Log(v))/(math.Log(yMax)-math.Log(yMin))*float64(panelH-padT-padB)
		}
		bottom := float64(oy + panelH - padB)
		fmt.Fprintf(&b, `<text class="ink" x="%d" y="%d" font-size="13" font-weight="600">%s</text>`+"\n", ox+padL, oy+16, se.Strategy)
		for _, v := range []float64{1, 10, 100, 1000, 10000} {
			y := py(time.Duration(v * float64(time.Millisecond)))
			fmt.Fprintf(&b, `<line class="grid" x1="%d" x2="%d" y1="%.1f" y2="%.1f"/>`+"\n", ox+padL, ox+panelW-padR, y, y)
			if i%cols == 0 {
				fmt.Fprintf(&b, `<text class="mute" x="%d" y="%.1f" font-size="10" text-anchor="end">%s</text>`+"\n", ox+padL-6, y+3, msTick(v))
			}
		}
		fmt.Fprintf(&b, `<line class="axis" x1="%d" x2="%d" y1="%.1f" y2="%.1f"/>`+"\n", ox+padL, ox+panelW-padR, bottom, bottom)
		for _, r := range rates {
			fmt.Fprintf(&b, `<text class="mute" x="%.1f" y="%.1f" font-size="10" text-anchor="middle">%s</text>`+"\n", px(r), bottom+14, rateTick(r))
		}
		y := py(slo)
		fmt.Fprintf(&b, `<line class="slo" x1="%d" x2="%d" y1="%.1f" y2="%.1f"/>`+"\n", ox+padL, ox+panelW-padR, y, y)
		for j, other := range s.Series {
			if j != i {
				fmt.Fprintf(&b, `<polyline class="ctx" points="%s"/>`+"\n", polyline(other.Points, px, py))
			}
		}
		fmt.Fprintf(&b, `<polyline class="ser" points="%s"/>`+"\n", polyline(se.Points, px, py))
		for _, p := range se.Points {
			class := "dot"
			if !p.CheckerPassed {
				class = "bad"
			}
			fmt.Fprintf(&b, `<circle class="%s" cx="%.1f" cy="%.1f" r="4.5"><title>%s at %g/s: p99 %s, goodput %.0f/s</title></circle>`+"\n",
				class, px(p.Rate), py(p.P99), se.Strategy, p.Rate, ms(p.P99), p.Goodput)
		}
	}
	fmt.Fprintf(&b, `<text class="ink2" x="%d" y="%d" font-size="11">arrival rate, requests/s (log)  ·  p99 latency from intended send time (log)  ·  dashed: %s  ·  hollow: a repetition failed the checker</text>`+"\n",
		padL, height-6, msTick(msf(slo)))
	b.WriteString("</svg>\n")
	return b.String()
}

func polyline(points []sweepPoint, px func(float64) float64, py func(time.Duration) float64) string {
	var parts []string
	for _, p := range points {
		parts = append(parts, fmt.Sprintf("%.1f,%.1f", px(p.Rate), py(p.P99)))
	}
	return strings.Join(parts, " ")
}

func msTick(v float64) string {
	if v >= 1000 {
		return fmt.Sprintf("%g s", v/1000)
	}
	return fmt.Sprintf("%g ms", v)
}

func rateTick(r float64) string {
	if r >= 1000 {
		return fmt.Sprintf("%gk", r/1000)
	}
	return fmt.Sprintf("%g", r)
}
