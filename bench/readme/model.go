package readme

import (
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
)

// Data is what the template sees. Everything in it is derived from
// results; nothing is a constant of this package except strategy order.
type Data struct {
	Stock      int
	UnitAfter  int
	Crowd      int
	Window     time.Duration
	PriceCents int64
	Env        Env

	Naive        NaiveSummary
	Serializable SerializableSummary
	Live         LiveSummary
	CO           COSummary
	DualWrite    DualWriteSummary
	Outbox       OutboxSummary
	Chaos        ChaosSummary
	Sweep        SweepSummary
	Flash        FlashSummary
	Stranded     StrandedSummary
	Saga         SagaSummary
	Burst        BurstSummary
	Power        PowerSummary
}

type Env struct {
	Host, VM, Limits, Generator string
	Pool                        string
}

type NaiveRun struct {
	Rate        float64
	Count       int
	Confirmed   int
	LostUpdates int
	Caught      bool
}

type NaiveSummary struct {
	Runs  []NaiveRun
	Worst NaiveRun
	// Every Phase 1 run oversold and was flagged.
	Caught, Total int
	// Chaos cells: the matrix runs, then the reruns of the cells that
	// passed.
	ChaosCaught, ChaosTotal   int
	ChaosPassed               []string
	RerunsCaught, RerunsTotal int
}

// RetryLoad is the runs of one strategy at one load.
type RetryLoad struct {
	Rate      float64
	Count     int
	Runs      int
	Oversold  int
	RetryRate string
	Exhausted string
}

type SerializableSummary struct {
	Serializable, Optimistic []RetryLoad
}

// LiveRow is the liveness of one strategy's correctness runs at one load.
type LiveRow struct {
	Strategy  string
	Rate      float64
	Count     int
	Runs      int
	Unknown   string
	P99       string
	WithStock string
	Unsold    string
	// Failed is every liveness check that failed in any of the runs.
	Failed []string
}

type LiveSummary struct {
	Stock      int
	MaxUnknown float64
	Bound      time.Duration
	Rows       []LiveRow
	// The highest load, and the strategies that failed a liveness check
	// there or at a lower one.
	TopRate              float64
	FailedTop, FailedLow []string
	// Strategies whose sold-out answers were all decided on an empty
	// shelf; Unlogged counts sold-out answers missing from the event log.
	NeverWithStock []string
	Unlogged       int
	// StrandedAgree: in every run, the sold-out answers the checker found
	// decided with stock equal the strategy's own stranded counter.
	StrandedAgree bool
}

type COSummary struct {
	Strategy, Stall        string
	Rate                   float64
	Users                  int
	Closed, Open           latency
	Ratio                  float64
	ClosedCores, OpenCores float64
}

type DualWriteSummary struct {
	Stall              string
	Count              int
	Missing            int
	Unknown            int
	FailedInvariants   []string
	Interval           string
	ReconciledHappened int
	ReconciledUnknown  int
	ReconciledPassed   bool
}

type OutboxSummary struct {
	Recovered    int
	Delays       string
	Restarts     string
	CrashPassed  bool
	DupInventory int
	DupOrder     int
	DupPassed    bool
	// CrashLog and DupLog are the event-log checks' outcome: empty when
	// the run predates them, else "passed" or the checks that failed.
	CrashLog string
	DupLog   string
}

type Scenario struct{ Name, Description string }

type Cell struct {
	Pass bool
	Text string
}

type ChaosRow struct {
	Scenario Scenario
	Cells    []Cell
}

// Finding is what the checker reported for one failed invariant of a cell.
type Finding struct {
	Scenario, Invariant, Kind, Detail string
}

type ChaosSummary struct {
	Strategies []string
	// Faults counts the scenarios that inject something; one row is the
	// fault-free control.
	Faults            int
	NaiveFindings     []Finding
	Rows              []ChaosRow
	Rate              float64
	Count             int
	Decline           float64
	Ambiguous         float64
	TTL               time.Duration
	Correct           []string
	CorrectCells      int
	CorrectViolations int
	Unknowns          int
	UnknownsResolved  int
	// LogChecked is true when every cell also checked inventory's event
	// log; its checks then count in the cells like the invariants.
	LogChecked bool
}

type SweepRow struct {
	Strategy     string
	Sustained    float64
	Knee         float64
	KneeWhy      string
	P99          time.Duration
	CheckerFails []float64
}

type Series struct {
	Strategy string
	Points   []sweepPoint
}

type SweepSummary struct {
	Rows              []SweepRow
	Series            []Series
	Transport         SweepRow
	Duration, Warmup  time.Duration
	Repetitions       int
	Buckets           int
	KneeRule          string
	MaxGeneratorCores float64
	DiscardedFailures []string
}

type FlashRow struct {
	Strategy     string
	Sold         string
	Unknown      string
	UnknownMax   int
	P99          string
	SoldOutAfter string
	Postgres     string
	Inventory    string
	Passed       bool
	// P99s and Unknowns are per burst, for the chart.
	P99s, Unknowns []float64
}

type FlashSummary struct {
	Rows    []FlashRow
	Reps    int
	AllSold bool
	// GeneratorCores is the most CPU the generator used in any burst.
	GeneratorCores float64
	AllPassed      bool
	Ship           FlashRow
	Pessimist      FlashRow
	// AlsoUnanswered are the strategies other than pessimistic that left
	// a buyer without an answer in some burst.
	AlsoUnanswered []string
	Losers         int
}

type StrandedCell struct {
	Answers int
	Share   float64
}

type StrandedRow struct {
	Buckets int
	Cells   []StrandedCell
	Unsold  string
}

type StrandedSummary struct {
	Demands []float64
	Rows    []StrandedRow
	Rate    float64
	Initial int
	Reps    int
	Passed  bool
}

// SagaRow is one strategy's saga curve. Knee is zero when no measured rate
// broke the rule.
type SagaRow struct {
	Strategy  string
	Sustained float64
	Knee      float64
	P99       time.Duration
	// Top is the highest rate this strategy was measured at.
	Top float64
}

type SagaSummary struct {
	Rows []SagaRow
	// MinKnee and MaxKnee span the strategies that reached a knee
	// (Kneed); Unkneed stayed within the rule at every measured rate.
	MinKnee, MaxKnee float64
	Kneed, Unkneed   []string
	// UnkneedTop is the highest rate every Unkneed strategy was measured at.
	UnkneedTop float64
	// Recovered are strategies with a rate above their knee that was
	// within the rule again: a slow point, not a capacity limit.
	Recovered             []string
	Duration, Warmup      time.Duration
	Repetitions           int
	TTL                   time.Duration
	TopRate               float64
	PostgresCPU, OrderCPU string
	Passed                bool
}

// strategyOrder is the brief's order: the broken baseline, its control,
// then the four correct strategies and the shipped variant of one.
var strategyOrder = []string{"naive", "naive-serializable", "pessimistic", "optimistic", "redis", "redis-reconciled", "buckets", "buckets-fallback"}

func ordered[T any](m map[string]T) []string {
	var names []string
	for _, s := range strategyOrder {
		if _, ok := m[s]; ok {
			names = append(names, s)
		}
	}
	return names
}

func build(r *results) (Data, error) {
	d := Data{
		Stock:      r.chaos.Stock.Initial,
		UnitAfter:  r.chaos.Stock.Initial + 1,
		PriceCents: r.chaos.Stock.PriceCents,
	}
	var err error
	if d.Env, err = env(r.chaos.Environment); err != nil {
		return d, err
	}
	for _, f := range []func(*Data, *results) error{
		naiveSummary, serializable, liveSummary, coordinated, dualWriteSummary, outboxSummary,
		chaosSummary, sweepSummary, flashSummary, strandedSummary, sagaSummary, burstSummary, powerSummary,
	} {
		if err := f(&d, r); err != nil {
			return d, err
		}
	}
	return d, nil
}

func env(e environment) (Env, error) {
	out := Env{Generator: e.Generator, Pool: e.PoolSize}
	host := strings.SplitN(e.Host, ", ", 2)
	if len(host) != 2 {
		return out, fmt.Errorf("host %q", e.Host)
	}
	b, err := bytesIn(host[1])
	if err != nil {
		return out, err
	}
	out.Host = fmt.Sprintf("%s, %s", host[0], gib(b))
	vm := strings.SplitN(e.DockerVM, ", ", 2)
	if len(vm) != 2 {
		return out, fmt.Errorf("docker vm %q", e.DockerVM)
	}
	if b, err = bytesIn(vm[1]); err != nil {
		return out, err
	}
	out.VM = fmt.Sprintf("%s, %s", strings.Replace(vm[0], "cpus", "CPUs", 1), gib(b))
	var limits []string
	for _, name := range []string{"postgres", "inventory", "redis"} {
		f := map[string]string{}
		for _, kv := range strings.Fields(e.Containers[name]) {
			k, v, _ := strings.Cut(kv, "=")
			f[k] = v
		}
		mem, err1 := strconv.ParseInt(f["mem"], 10, 64)
		cpus, err2 := strconv.ParseInt(f["nanocpus"], 10, 64)
		if err1 != nil || err2 != nil {
			return out, fmt.Errorf("container %s: %q", name, e.Containers[name])
		}
		limits = append(limits, fmt.Sprintf("%s %s, %d MiB", name, cpuCount(float64(cpus)/1e9), mem>>20))
	}
	out.Limits = strings.Join(limits, "; ")
	return out, nil
}

func bytesIn(s string) (int64, error) {
	return strconv.ParseInt(strings.TrimSuffix(s, " bytes"), 10, 64)
}

func gib(b int64) string {
	g := float64(b) / (1 << 30)
	if g == float64(int64(g)) {
		return fmt.Sprintf("%d GiB", int64(g))
	}
	return fmt.Sprintf("%.2f GiB", g)
}

func cpuCount(n float64) string {
	if n == 1 {
		return "1 CPU"
	}
	return fmt.Sprintf("%g CPUs", n)
}

func naiveSummary(d *Data, r *results) error {
	n := &d.Naive
	for _, run := range r.naive.Runs {
		nr := NaiveRun{
			Rate: run.Load.Rate, Count: run.Load.Count, Confirmed: run.Confirmed,
			LostUpdates: run.LostUpdates, Caught: slices.Contains(run.Verdict.failed(), "no-oversell"),
		}
		n.Runs = append(n.Runs, nr)
		n.Total++
		if nr.Caught {
			n.Caught++
		}
		if run.Confirmed > n.Worst.Confirmed {
			n.Worst = nr
		}
	}
	for _, c := range r.chaos.Cells {
		if c.Strategy != "naive" {
			continue
		}
		n.ChaosTotal++
		if len(c.Verdict.failed()) > 0 {
			n.ChaosCaught++
		} else {
			n.ChaosPassed = append(n.ChaosPassed, c.Scenario.Name)
		}
	}
	for _, c := range r.naiveReruns {
		n.RerunsTotal++
		if slices.Contains(c.Verdict.failed(), "no-oversell") {
			n.RerunsCaught++
		}
	}
	if n.Total == 0 || n.ChaosTotal == 0 {
		return fmt.Errorf("no naive runs")
	}
	return nil
}

func serializable(d *Data, r *results) error {
	var err error
	if d.Serializable.Serializable, err = retryLoads(r, "naive-serializable"); err != nil {
		return err
	}
	d.Serializable.Optimistic, err = retryLoads(r, "optimistic")
	return err
}

// retryLoads groups a strategy's correctness runs by load, in the order the
// loads first appear: aborts per attempt depend on the arrival rate, so runs
// at different rates are not one range.
func retryLoads(r *results, strategy string) ([]RetryLoad, error) {
	runs := r.correct.Runs[strategy]
	if len(runs) == 0 {
		return nil, fmt.Errorf("no %s correctness runs", strategy)
	}
	type load struct {
		rate  float64
		count int
	}
	var order []load
	retries, exhausted := map[load][]float64{}, map[load][]float64{}
	oversold := map[load]int{}
	for _, run := range runs {
		l := load{run.Load.Rate, run.Load.Count}
		if _, seen := retries[l]; !seen {
			order = append(order, l)
		}
		retries[l] = append(retries[l], 100*float64(run.Counters.Conflicts)/float64(run.Counters.Attempts))
		exhausted[l] = append(exhausted[l], float64(run.Counters.Exhausted))
		if slices.Contains(run.Verdict.failed(), "no-oversell") {
			oversold[l]++
		}
	}
	var out []RetryLoad
	for _, l := range order {
		out = append(out, RetryLoad{
			Rate: l.rate, Count: l.count, Runs: len(retries[l]), Oversold: oversold[l],
			RetryRate: span(retries[l], "%.1f", "%"), Exhausted: span(exhausted[l], "%.0f", ""),
		})
	}
	return out, nil
}

// liveSummary groups every correctness run by strategy and load, as
// retryLoads does, and reads its liveness verdict and answers.
func liveSummary(d *Data, r *results) error {
	c := r.live
	if c.Liveness.LatencyBound == 0 {
		return fmt.Errorf("correctness_sync_decision_log.json has no liveness_config")
	}
	l := LiveSummary{Stock: c.Stock.Initial, MaxUnknown: c.Liveness.MaxUnknownFraction, Bound: c.Liveness.LatencyBound, StrandedAgree: true}
	type load struct {
		rate  float64
		count int
	}
	failedTop, failedLow := map[string]bool{}, map[string]bool{}
	for _, strategy := range ordered(c.Runs) {
		var order []load
		unknown, p99, withStock, unsold := map[load][]float64{}, map[load][]float64{}, map[load][]float64{}, map[load][]float64{}
		unbounded := map[load]bool{}
		failed := map[load]map[string]bool{}
		everWithStock := false
		for _, run := range c.Runs[strategy] {
			a := run.Answers
			if a == nil || run.Liveness == nil {
				return fmt.Errorf("%s correctness run has no liveness verdict", strategy)
			}
			k := load{run.Load.Rate, run.Load.Count}
			if _, seen := unknown[k]; !seen {
				order = append(order, k)
				failed[k] = map[string]bool{}
			}
			unknown[k] = append(unknown[k], 100*float64(a.Unknown)/float64(a.Total))
			p99[k] = append(p99[k], msf(a.P99))
			unbounded[k] = unbounded[k] || a.P99Unbounded
			withStock[k] = append(withStock[k], float64(a.SoldOutWithStock))
			unsold[k] = append(unsold[k], float64(a.Unsold))
			everWithStock = everWithStock || a.SoldOutWithStock > 0
			l.StrandedAgree = l.StrandedAgree && a.SoldOutWithStock == run.Counters.Stranded
			l.Unlogged += a.Unlogged
			for _, check := range run.Liveness.failed() {
				failed[k][check] = true
			}
			l.TopRate = max(l.TopRate, run.Load.Rate)
		}
		if !everWithStock {
			l.NeverWithStock = append(l.NeverWithStock, strategy)
		}
		for _, k := range order {
			row := LiveRow{
				Strategy: strategy, Rate: k.rate, Count: k.count, Runs: len(unknown[k]),
				Unknown: span(unknown[k], "%.1f", "%"), P99: span(p99[k], "%.1f", " ms"),
				WithStock: span(withStock[k], "%.0f", ""), Unsold: span(unsold[k], "%.0f", ""),
				Failed: slices.Sorted(mapKeys(failed[k])),
			}
			if unbounded[k] {
				row.P99 = "unbounded"
			}
			l.Rows = append(l.Rows, row)
		}
	}
	for _, row := range l.Rows {
		if len(row.Failed) == 0 {
			continue
		}
		if row.Rate == l.TopRate {
			failedTop[row.Strategy] = true
		} else {
			failedLow[row.Strategy] = true
		}
	}
	for _, s := range strategyOrder {
		if failedTop[s] {
			l.FailedTop = append(l.FailedTop, s)
		}
		if failedLow[s] {
			l.FailedLow = append(l.FailedLow, s)
		}
	}
	d.Live = l
	return nil
}

func coordinated(d *Data, r *results) error {
	c := r.co
	if c.Closed.Latency.P99 == 0 || c.Open.Latency.P99 == 0 {
		return fmt.Errorf("coordinated omission: missing p99")
	}
	d.CO = COSummary{
		Strategy: c.Strategy, Stall: c.Stall, Rate: c.Open.Run.Load.Rate, Users: c.Users,
		Closed: c.Closed.Latency, Open: c.Open.Latency,
		Ratio:       float64(c.Open.Latency.P99) / float64(c.Closed.Latency.P99),
		ClosedCores: c.Closed.Run.Summary.GeneratorCores, OpenCores: c.Open.Run.Summary.GeneratorCores,
	}
	return nil
}

func dualWriteSummary(d *Data, r *results) error {
	w, rc := r.dualWrite, r.reconciled
	d.DualWrite = DualWriteSummary{
		Stall: w.Stall, Count: w.Run.Load.Count, Missing: w.UnitsMissing, Unknown: w.Run.Ops.Unknown,
		FailedInvariants: w.Run.Verdict.failed(),
		Interval:         rc.Interval, ReconciledHappened: rc.Run.Ops.UnknownHappened,
		ReconciledUnknown: rc.Run.Ops.Unknown, ReconciledPassed: len(rc.Run.Verdict.failed()) == 0,
	}
	interval, err := time.ParseDuration(rc.Interval)
	if err != nil {
		return fmt.Errorf("reconcile interval: %w", err)
	}
	d.DualWrite.Interval = fmt.Sprintf("%g ms", msf(interval))
	if w.UnitsMissing == 0 || !d.DualWrite.ReconciledPassed {
		return fmt.Errorf("dual write results no longer show the failure and the fix")
	}
	return nil
}

func outboxSummary(d *Data, r *results) error {
	var delays []float64
	for _, c := range r.crash.Recovered {
		delays = append(delays, c.Published.Sub(c.Created).Seconds())
	}
	var restarts []string
	for _, s := range []string{"inventory", "order"} {
		restarts = append(restarts, fmt.Sprintf("%s %d times", s, r.crash.Run.Restarts[s]))
	}
	d.Outbox = OutboxSummary{
		Recovered: len(r.crash.Recovered), Delays: span(delays, "%.1f", " s"),
		Restarts:     strings.Join(restarts, " and "),
		CrashPassed:  len(r.crash.Run.Verdict.failed()) == 0,
		DupInventory: r.duplicates.Run.Absorbed["inventory"], DupOrder: r.duplicates.Run.Absorbed["order"],
		DupPassed: len(r.duplicates.Run.Verdict.failed()) == 0,
		CrashLog:  logOutcome(r.crash.Run.EventLog),
		DupLog:    logOutcome(r.duplicates.Run.EventLog),
	}
	return nil
}

func logOutcome(v verdict) string {
	if len(v) == 0 {
		return ""
	}
	if failed := v.failed(); len(failed) > 0 {
		return strings.Join(failed, ", ")
	}
	return "passed"
}

func chaosSummary(d *Data, r *results) error {
	m := r.chaos
	c := &d.Chaos
	c.Decline, c.Ambiguous, c.TTL = m.Baseline.Decline, m.Baseline.Ambiguous, m.Baseline.TTL
	type key struct{ strategy, scenario string }
	cells := map[key]Cell{}
	present := map[string]bool{}
	findings := map[string][]Finding{}
	c.LogChecked = len(m.Cells) > 0
	for _, cell := range m.Cells {
		present[cell.Strategy] = true
		c.Rate, c.Count = cell.Load.Rate, cell.Load.Count
		c.LogChecked = c.LogChecked && len(cell.EventLog) > 0
		checks := verdict{}
		maps.Copy(checks, cell.Verdict)
		maps.Copy(checks, cell.EventLog)
		failed := checks.failed()
		text := "pass"
		if len(failed) > 0 {
			var parts []string
			for _, f := range failed {
				parts = append(parts, fmt.Sprintf("%s %d", f, checks[f].Violations))
			}
			text = "**FAIL** " + strings.Join(parts, ", ")
		}
		cells[key{cell.Strategy, cell.Scenario.Name}] = Cell{Pass: len(failed) == 0, Text: text}
		if cell.Strategy == "naive" {
			for _, f := range failed {
				v := cell.Violations[f]
				findings[cell.Scenario.Name] = append(findings[cell.Scenario.Name],
					Finding{cell.Scenario.Name, f, v.Kind, v.Detail})
			}
		} else {
			c.CorrectCells++
			c.CorrectViolations += checks.violations()
			c.Unknowns += cell.Ops.Unknown
			c.UnknownsResolved += cell.Ops.UnknownHappened + cell.Ops.UnknownNotHappened
		}
	}
	c.Strategies = ordered(present)
	for _, s := range c.Strategies {
		if s != "naive" {
			c.Correct = append(c.Correct, s)
		}
	}
	for _, s := range m.Scenarios {
		if s.Name != "none" {
			c.Faults++
		}
		c.NaiveFindings = append(c.NaiveFindings, findings[s.Name]...)
		row := ChaosRow{Scenario: Scenario{s.Name, s.Description}}
		for _, strategy := range c.Strategies {
			cell, ok := cells[key{strategy, s.Name}]
			if !ok {
				return fmt.Errorf("chaos matrix: no cell for %s × %s", strategy, s.Name)
			}
			row.Cells = append(row.Cells, cell)
		}
		c.Rows = append(c.Rows, row)
	}
	return nil
}

func sweepSummary(d *Data, r *results) error {
	s := &d.Sweep
	var goodput float64
	for _, name := range append(ordered(r.sweeps), "transport") {
		sw, ok := r.sweeps[name]
		if !ok {
			return fmt.Errorf("no sweep for %s", name)
		}
		s.Duration, s.Warmup, s.Repetitions, s.Buckets, s.KneeRule = sw.Duration, sw.Warmup, sw.Repetitions, sw.Buckets, sw.KneeRule
		var err error
		if goodput, err = goodputBound(sw.KneeRule); err != nil {
			return err
		}
		row := SweepRow{Strategy: name, Sustained: sw.Curve.Sustained, Knee: sw.Curve.Knee}
		for _, p := range sw.Curve.Points {
			s.MaxGeneratorCores = max(s.MaxGeneratorCores, p.GeneratorCores)
			if p.Rate == row.Sustained {
				row.P99 = p.P99
			}
			if p.Rate == row.Knee {
				if p.Goodput < goodput*p.Rate {
					row.KneeWhy = fmt.Sprintf("goodput %.0f/s", p.Goodput)
				} else {
					row.KneeWhy = "p99 " + ms(p.P99)
				}
			}
			if !p.CheckerPassed {
				row.CheckerFails = append(row.CheckerFails, p.Rate)
			}
			for _, x := range p.Discarded {
				for _, inv := range slices.Sorted(mapKeys(x.Verdict)) {
					if x.Verdict[inv] == "FAIL" && name != "naive" {
						s.DiscardedFailures = append(s.DiscardedFailures,
							fmt.Sprintf("%s at %g/s (%s)", name, p.Rate, inv))
					}
				}
			}
		}
		if row.P99 == 0 {
			return fmt.Errorf("sweep %s: no point at its sustained rate", name)
		}
		if name == "transport" {
			s.Transport = row
			continue
		}
		s.Rows = append(s.Rows, row)
		s.Series = append(s.Series, Series{Strategy: name, Points: sw.Curve.Points})
	}
	return nil
}

func flashSummary(d *Data, r *results) error {
	f := &d.Flash
	f.AllSold, f.AllPassed = true, true
	for _, name := range ordered(r.flash) {
		fs := r.flash[name]
		d.Crowd, d.Window = fs.Crowd, fs.Window
		var sold, unknown, p99, soldOut, pg, inv []float64
		row := FlashRow{Strategy: name, Passed: true}
		for _, rep := range fs.Reps {
			sold = append(sold, float64(rep.Sold))
			unknown = append(unknown, float64(rep.Load.Unknown))
			row.UnknownMax = max(row.UnknownMax, rep.Load.Unknown)
			p99 = append(p99, msf(rep.Load.P99))
			soldOut = append(soldOut, msf(rep.SoldOutAfter))
			f.GeneratorCores = max(f.GeneratorCores, rep.Summary.GeneratorCores)
			pg = append(pg, rep.ContainerCPU["postgres"])
			inv = append(inv, rep.ContainerCPU["inventory"])
			if rep.Sold != fs.Initial {
				f.AllSold = false
			}
			if len(rep.Verdict.failed()) > 0 {
				row.Passed, f.AllPassed = false, false
			}
		}
		f.Reps = len(fs.Reps)
		row.P99s, row.Unknowns = p99, unknown
		row.Sold = span(sold, "%.0f", "")
		row.Unknown = span(unknown, "%.0f", "")
		row.P99 = span(p99, "%.1f", " ms")
		row.SoldOutAfter = span(soldOut, "%.1f", " ms")
		row.Postgres = span(pg, "%.2f", "")
		row.Inventory = span(inv, "%.2f", "")
		f.Rows = append(f.Rows, row)
		if row.UnknownMax > 0 && name != "pessimistic" {
			f.AlsoUnanswered = append(f.AlsoUnanswered, name)
		}
		switch name {
		case "redis-reconciled":
			f.Ship = row
		case "pessimistic":
			f.Pessimist = row
		}
	}
	// Ranked as a buyer would rank them: fewest left without an answer,
	// then the shortest wait.
	slices.SortStableFunc(f.Rows, func(a, b FlashRow) int { return a.UnknownMax - b.UnknownMax })
	f.Losers = d.Crowd - d.Stock
	if f.Ship.Strategy == "" || f.Pessimist.Strategy == "" {
		return fmt.Errorf("flash sale: redis-reconciled or pessimistic missing")
	}
	return nil
}

func strandedSummary(d *Data, r *results) error {
	s := &d.Stranded
	s.Passed = true
	byN := map[int]map[float64]stranded{}
	for _, st := range r.stranded {
		if st.Strategy != "buckets" {
			continue
		}
		if byN[st.Buckets] == nil {
			byN[st.Buckets] = map[float64]stranded{}
		}
		byN[st.Buckets][st.BuyersPerUnit] = st
		if !slices.Contains(s.Demands, st.BuyersPerUnit) {
			s.Demands = append(s.Demands, st.BuyersPerUnit)
		}
		s.Rate, s.Initial, s.Reps = st.Rate, st.Initial, len(st.Reps)
	}
	slices.Sort(s.Demands)
	ns := slices.Sorted(mapKeys(byN))
	for _, n := range ns {
		row := StrandedRow{Buckets: n}
		for _, demand := range s.Demands {
			st, ok := byN[n][demand]
			if !ok {
				return fmt.Errorf("stranded: no run for N=%d at %g×", n, demand)
			}
			var answers, fails []float64
			var unsold []string
			for _, rep := range st.Reps {
				answers = append(answers, float64(rep.Stranded))
				fails = append(fails, float64(rep.Summary.Fail))
				unsold = append(unsold, strconv.Itoa(rep.Unsold))
				if len(rep.Verdict.failed()) > 0 {
					s.Passed = false
				}
			}
			cell := StrandedCell{Answers: int(median(answers))}
			if f := median(fails); f > 0 {
				cell.Share = 100 * median(answers) / f
			}
			row.Cells = append(row.Cells, cell)
			if demand == s.Demands[0] {
				row.Unsold = strings.Join(unsold, ", ")
			}
		}
		s.Rows = append(s.Rows, row)
	}
	return nil
}

func sagaSummary(d *Data, r *results) error {
	s := &d.Saga
	s.Passed = true
	var pg, order []float64
	for _, name := range ordered(r.saga) {
		sw := r.saga[name]
		s.Duration, s.Warmup, s.Repetitions, s.TTL = sw.Duration, sw.Warmup, sw.Repetitions, sw.Faults.TTL
		row := SagaRow{Strategy: name, Sustained: sw.Sustained, Knee: sw.Knee}
		for _, p := range sw.Points {
			if p.Rate == sw.Sustained {
				row.P99 = p.P99
			}
			row.Top = max(row.Top, p.Rate)
			for _, rep := range p.Reps {
				if len(rep.Verdict.failed()) > 0 {
					s.Passed = false
				}
			}
		}
		if sw.Knee == 0 {
			if len(s.Unkneed) == 0 || row.Top < s.UnkneedTop {
				s.UnkneedTop = row.Top
			}
			s.Unkneed = append(s.Unkneed, name)
		} else {
			s.Kneed = append(s.Kneed, name)
			if s.MinKnee == 0 || sw.Knee < s.MinKnee {
				s.MinKnee = sw.Knee
			}
			s.MaxKnee = max(s.MaxKnee, sw.Knee)
			for _, p := range sw.Points {
				if p.Rate > sw.Knee && p.WithinSLO {
					s.Recovered = append(s.Recovered, name)
					break
				}
			}
		}
		s.Rows = append(s.Rows, row)
	}
	// The CPU at the highest rate every strategy was measured at shows what
	// bounds the saga whatever the strategy.
	for i, name := range ordered(r.saga) {
		var top float64
		for _, p := range r.saga[name].Points {
			top = max(top, p.Rate)
		}
		if i == 0 || top < s.TopRate {
			s.TopRate = top
		}
	}
	for _, name := range ordered(r.saga) {
		for _, p := range r.saga[name].Points {
			if p.Rate != s.TopRate {
				continue
			}
			for _, rep := range p.Reps {
				pg = append(pg, rep.ContainerCPU["postgres"])
				order = append(order, rep.ContainerCPU["order"])
			}
		}
	}
	if len(pg) == 0 {
		return fmt.Errorf("saga: no repetition at %g/s", s.TopRate)
	}
	s.PostgresCPU = span(pg, "%.2f", "")
	s.OrderCPU = span(order, "%.2f", "")
	return nil
}

// BurstRow is one strategy's crowd through the saga, without and with the
// sold-out gate; each field is a range across repetitions.
type BurstRow struct {
	Strategy string
	Without  BurstCell
	With     BurstCell
}

type BurstCell struct {
	Sold, Unknown, Orders, P99, WithStock string
	// UnknownMax is the most buyers left without an answer in any burst.
	UnknownMax int
	// Unknowns is per burst, for the chart.
	Unknowns []float64
}

type BurstSummary struct {
	Rows           []BurstRow
	Crowd, Initial int
	Window         time.Duration
	Reps           int
	// AllSold is true when every burst, gated or not, sold every unit.
	AllSold bool
	// Passed is true when every burst passed every invariant and every
	// event-log check.
	Passed bool
	// Answered are the strategies that, gated, left no buyer unanswered
	// in any burst; Unanswered left some.
	Answered, Unanswered []string
	// UngatedUnknown spans the buyers left unanswered without the gate,
	// over every strategy and burst; GatedP99 spans p99 with it.
	UngatedUnknown, GatedP99 string
}

func burstCell(b sagaBurst, s *BurstSummary) BurstCell {
	var sold, unknown, orders, p99, stock []float64
	var c BurstCell
	for _, rep := range b.Reps {
		sold = append(sold, float64(rep.Sold))
		unknown = append(unknown, float64(rep.Answers.Unknown))
		orders = append(orders, float64(rep.Orders))
		p99 = append(p99, msf(rep.Answers.P99))
		stock = append(stock, float64(rep.Answers.WithStock))
		c.UnknownMax = max(c.UnknownMax, rep.Answers.Unknown)
		if rep.Sold != b.Initial {
			s.AllSold = false
		}
		if len(rep.Verdict.failed())+len(rep.EventLog.failed()) > 0 {
			s.Passed = false
		}
	}
	c.Unknowns = unknown
	c.Sold = span(sold, "%.0f", "")
	c.Unknown = span(unknown, "%.0f", "")
	c.Orders = span(orders, "%.0f", "")
	c.P99 = span(p99, "%.1f", " ms")
	c.WithStock = span(stock, "%.0f", "")
	return c
}

func burstSummary(d *Data, r *results) error {
	s := &d.Burst
	s.AllSold, s.Passed = true, true
	var ungated, gatedP99 []float64
	for _, name := range ordered(r.burst) {
		b, ok := r.burstGated[name]
		if !ok {
			return fmt.Errorf("saga burst: %s has no gated run", name)
		}
		s.Crowd, s.Initial, s.Window, s.Reps = b.Crowd, b.Initial, b.Window, len(b.Reps)
		row := BurstRow{Strategy: name, Without: burstCell(r.burst[name], s), With: burstCell(b, s)}
		for _, rep := range r.burst[name].Reps {
			ungated = append(ungated, float64(rep.Answers.Unknown))
		}
		for _, rep := range b.Reps {
			gatedP99 = append(gatedP99, msf(rep.Answers.P99))
		}
		if row.With.UnknownMax == 0 {
			s.Answered = append(s.Answered, name)
		} else {
			s.Unanswered = append(s.Unanswered, name)
		}
		s.Rows = append(s.Rows, row)
	}
	if len(s.Rows) == 0 {
		return fmt.Errorf("saga burst: no results")
	}
	s.UngatedUnknown = span(ungated, "%.0f", "")
	s.GatedP99 = span(gatedP99, "%.1f", " ms")
	return nil
}

// PowerSummary counts the result files that record their power source,
// and those whose run started on battery.
type PowerSummary struct{ Battery, Total int }

func powerSummary(d *Data, r *results) error {
	for _, p := range r.power {
		d.Power.Total++
		if strings.Contains(p, "Battery") {
			d.Power.Battery++
		}
	}
	if d.Power.Total == 0 {
		return fmt.Errorf("no result file records its power source")
	}
	return nil
}

var goodputRule = regexp.MustCompile(`goodput < (\d+)% of offered`)

// goodputBound takes the goodput fraction from the knee rule the sweep
// recorded, so a knee is explained by the rule that found it.
func goodputBound(rule string) (float64, error) {
	m := goodputRule.FindStringSubmatch(rule)
	if m == nil {
		return 0, fmt.Errorf("knee rule %q names no goodput bound", rule)
	}
	pct, err := strconv.Atoi(m[1])
	return float64(pct) / 100, err
}

// Of returns the row for strategy, or the zero row.
func (s SweepSummary) Of(strategy string) SweepRow {
	for _, r := range append(s.Rows, s.Transport) {
		if r.Strategy == strategy {
			return r
		}
	}
	return SweepRow{}
}

// span renders the range of xs, or the single value when they agree.
func span(xs []float64, format, unit string) string {
	if len(xs) == 0 {
		return ""
	}
	lo, hi := slices.Min(xs), slices.Max(xs)
	a, b := fmt.Sprintf(format, lo), fmt.Sprintf(format, hi)
	if a == b {
		return a + unit
	}
	return a + " to " + b + unit
}

func median(xs []float64) float64 {
	s := slices.Sorted(slices.Values(xs))
	if len(s)%2 == 1 {
		return s[len(s)/2]
	}
	return (s[len(s)/2-1] + s[len(s)/2]) / 2
}

func msf(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }

func ms(d time.Duration) string { return fmt.Sprintf("%.1f ms", msf(d)) }

func mapKeys[K comparable, V any](m map[K]V) func(func(K) bool) {
	return func(yield func(K) bool) {
		for k := range m {
			if !yield(k) {
				return
			}
		}
	}
}
