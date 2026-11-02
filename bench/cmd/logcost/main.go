// Command logcost measures what inventory's decision log costs, under the
// rule LEARNINGS.md records ("After Phase 6: what the decision log costs"),
// written before this ran. It pilots the knee with the log off, measures
// off, sync and async in rotated order at a rate below the knee and one
// near it, kills inventory under load to test that no answered request
// loses its record, and summarises by the rule.
//
// Every run is a file under results/<dir>; a run that already has one is
// not measured again, so an interrupted measurement resumes.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/beriltatli/no-oversell/bench"
	"github.com/beriltatli/no-oversell/checker/history"
	"github.com/beriltatli/no-oversell/loadgen"
)

var modes = []string{"off", "sync", "async"}

// The sweep's knee rule (bench/cmd/sweep), applied to definite answers
// instead of sales: past sell-out, an answer is what a buyer waits for.
const (
	sloP99     = 100 * time.Millisecond
	sloGoodput = 0.95
)

type config struct {
	strategy  string
	stock     int
	duration  time.Duration
	warmup    time.Duration
	runs      int
	cooldown  time.Duration
	pilot     []float64
	crashRuns int
	crashAt   time.Duration
	dir       string
}

func main() {
	var c config
	flag.StringVar(&c.strategy, "strategy", "optimistic", "inventory strategy")
	flag.IntVar(&c.stock, "stock", 500, "units; they sell out inside the warm-up")
	flag.DurationVar(&c.duration, "duration", 10*time.Second, "arrival window per run")
	flag.DurationVar(&c.warmup, "warmup", 2*time.Second, "leading part of the window excluded")
	flag.IntVar(&c.runs, "runs", 5, "runs per condition per rate")
	flag.DurationVar(&c.cooldown, "cooldown", 45*time.Second, "pause before every run")
	// A doubling grid cannot serve the rule: half the knee is always the
	// rate below it, so "below" and "near" coincide. 12000 splits the step
	// where this machine's knee lies.
	pilot := flag.String("pilot", "2000,4000,8000,12000,16000,32000", "pilot rates, log off, to find the knee")
	flag.IntVar(&c.crashRuns, "crash-runs", 3, "runs per mode with inventory killed under load")
	flag.DurationVar(&c.crashAt, "crash-at", 4*time.Second, "when into a crash run inventory is killed")
	flag.StringVar(&c.dir, "dir", "phase6/logcost", "directory under results/")
	flag.Parse()
	for _, f := range strings.Split(*pilot, ",") {
		r, err := strconv.ParseFloat(f, 64)
		if err != nil {
			fmt.Fprintln(os.Stderr, "logcost: -pilot:", err)
			os.Exit(2)
		}
		c.pilot = append(c.pilot, r)
	}
	if err := run(context.Background(), c); err != nil {
		fmt.Fprintln(os.Stderr, "logcost:", err)
		os.Exit(1)
	}
}

// Result is one run.
type Result struct {
	Phase    string  `json:"phase"` // pilot, measure or crash
	Mode     string  `json:"mode"`
	Rate     float64 `json:"rate"`
	Block    int     `json:"block"`
	Position int     `json:"position"`

	P50     time.Duration `json:"p50_ns"`
	P99     time.Duration `json:"p99_ns"`
	Offered float64       `json:"offered_per_s"`
	// Goodput is definite answers per second in the window: sales, sold
	// out and refusals, everything inventory decided and said.
	Goodput float64 `json:"goodput_per_s"`
	Unknown int     `json:"unknown_in_window"`

	GeneratorCores float64                `json:"generator_cores"`
	Log            bench.DecisionLogStats `json:"decision_log"`
	Records        Records                `json:"records"`

	HostNoiseBefore bench.HostNoise `json:"host_noise_before"`
	HostNoiseDuring bench.HostNoise `json:"host_noise_during"`
	ThermalBefore   string          `json:"pmset_therm_before"`
	ThermalAfter    string          `json:"pmset_therm_after"`
	Started         time.Time       `json:"started"`
	Dir             string          `json:"run_dir"`
}

// Records holds a run's log against its history. Answered counts requests
// inventory decided and said over HTTP (200, 404, 409, 429); every one of
// them must have a record. A request that timed out or was refused at
// connect may never have been decided, so it is counted, not required.
type Records struct {
	Sent             int  `json:"requests_sent"`
	Logged           int  `json:"records"`
	Answered         int  `json:"answered"`
	AnsweredUnlogged int  `json:"answered_without_record"`
	Undecided        int  `json:"not_answered"`
	UndecidedLogged  int  `json:"not_answered_with_record"`
	EqualsSent       bool `json:"records_equal_sent"`
}

func run(ctx context.Context, c config) error {
	h, err := bench.New(ctx)
	if err != nil {
		return err
	}
	defer h.Close()
	m := &measurer{h: h, c: c}

	var pilots []Result
	for i, rate := range c.pilot {
		r, err := m.one(ctx, Result{Phase: "pilot", Mode: "off", Rate: rate, Position: i}, nil)
		if err != nil {
			return err
		}
		pilots = append(pilots, r)
	}
	below, near, knee, err := pickRates(pilots)
	if err != nil {
		return err
	}
	fmt.Printf("pilot: knee %g/s; measuring at %g/s (below) and %g/s (near)\n", knee, below, near)

	var measured []Result
	for _, rate := range []float64{below, near} {
		for block := range c.runs {
			for pos, mode := range rotate(modes, block) {
				r, err := m.one(ctx, Result{Phase: "measure", Mode: mode, Rate: rate, Block: block, Position: pos}, nil)
				if err != nil {
					return err
				}
				measured = append(measured, r)
			}
		}
	}

	var crashes []Result
	for block := range c.crashRuns {
		for pos, mode := range rotate([]string{"sync", "async"}, block) {
			r, err := m.one(ctx, Result{Phase: "crash", Mode: mode, Rate: below, Block: block, Position: pos}, m.kill)
			if err != nil {
				return err
			}
			crashes = append(crashes, r)
		}
	}

	s := summarise(c, knee, below, near, pilots, measured, crashes)
	if err := h.WriteResult(filepath.Join(c.dir, "summary.json"), s); err != nil {
		return err
	}
	printSummary(s)
	return nil
}

type measurer struct {
	h *bench.Harness
	c config
}

// one measures a run, or reads it back if a previous invocation did.
func (m *measurer) one(ctx context.Context, r Result, during func(context.Context) error) (Result, error) {
	name := fmt.Sprintf("%s-%06.0f-%d-%s.json", r.Phase, r.Rate, r.Block, r.Mode)
	path := filepath.Join(m.h.Root, "results", m.c.dir, name)
	if b, err := os.ReadFile(path); err == nil {
		var done Result
		if err := json.Unmarshal(b, &done); err != nil {
			return r, fmt.Errorf("%s: %w", path, err)
		}
		fmt.Printf("%-7s %-5s %6.0f/s block %d: already measured\n", r.Phase, r.Mode, r.Rate, r.Block)
		return done, nil
	}

	select {
	case <-time.After(m.c.cooldown):
	case <-ctx.Done():
		return r, ctx.Err()
	}
	if err := m.h.RecreateInventory(ctx, m.c.strategy, "DECISION_LOG="+r.Mode); err != nil {
		return r, err
	}
	var err error
	if r.HostNoiseBefore, err = bench.WaitForQuietHost(ctx, 10*time.Minute); err != nil {
		return r, err
	}
	r.ThermalBefore = therm(ctx)
	if err := m.h.Reset(ctx, bench.Stock{SKU: "flash-1", Initial: m.c.stock, PriceCents: 4999, Buckets: 8}); err != nil {
		return r, err
	}
	cfg := loadgen.Config{
		URL: m.h.ServiceURL, SKU: "flash-1", Rate: r.Rate, Count: int(r.Rate * m.c.duration.Seconds()),
		Timeout: 5 * time.Second, MaxConns: 256, KeyPrefix: "logcost-",
	}
	r.Started = time.Now()
	cpuBefore, err := bench.SampleCPUTimes(ctx)
	if err != nil {
		return r, err
	}
	// Histories stay in results/runs, which is not committed: at these
	// rates one is tens of megabytes.
	r.Dir = filepath.Join("runs", "logcost", strings.TrimSuffix(name, ".json"))
	run, err := m.h.Execute(ctx, m.c.strategy, cfg, bench.Generator{}, during, filepath.Join("logcost", strings.TrimSuffix(name, ".json")))
	if err != nil {
		return r, err
	}
	cpuAfter, err := bench.SampleCPUTimes(ctx)
	if err != nil {
		return r, err
	}
	r.HostNoiseDuring = cpuAfter.NoiseSince(cpuBefore, time.Since(r.Started))
	r.ThermalAfter = therm(ctx)

	window(&r, run.History, m.c.warmup, m.c.duration)
	r.GeneratorCores = run.Summary.GeneratorCores
	r.Log = run.DecisionLog
	r.Records = records(run)
	fmt.Printf("%-7s %-5s %6.0f/s block %d: p50 %8s p99 %8s goodput %7.0f/s of %7.0f  unknown %5d  records %d/%d sent, %d answered unlogged  gen %.2f cores  host %.2f cores\n",
		r.Phase, r.Mode, r.Rate, r.Block, ms(r.P50), ms(r.P99), r.Goodput, r.Offered, r.Unknown,
		r.Records.Logged, r.Records.Sent, r.Records.AnsweredUnlogged, r.GeneratorCores, r.HostNoiseDuring.Cores)
	return r, m.h.WriteResult(filepath.Join(m.c.dir, name), r)
}

// kill SIGKILLs inventory partway through the load, so whatever its
// producer still buffered dies with it, then starts it again.
func (m *measurer) kill(ctx context.Context) error {
	select {
	case <-time.After(m.c.crashAt):
	case <-ctx.Done():
		return ctx.Err()
	}
	if out, err := exec.CommandContext(ctx, "docker", "kill", "--signal", "KILL", "no-oversell-inventory-1").CombinedOutput(); err != nil {
		return fmt.Errorf("kill inventory: %v: %s", err, out)
	}
	// The restart policy may already be bringing it back; docker start
	// then fails, and only being up again matters.
	exec.CommandContext(ctx, "docker", "start", "no-oversell-inventory-1").Run()
	deadline := time.Now().Add(time.Minute)
	for time.Now().Before(deadline) {
		out, err := exec.CommandContext(ctx, "docker", "inspect", "-f", "{{.State.Running}}", "no-oversell-inventory-1").Output()
		if err == nil && strings.TrimSpace(string(out)) == "true" {
			return nil
		}
		time.Sleep(200 * time.Millisecond)
	}
	return errors.New("inventory did not come back within a minute of the kill")
}

func window(r *Result, ops []history.Op, from, to time.Duration) {
	p := bench.Measure(ops, from, to)
	r.P50, r.P99, r.Offered, r.Unknown = p.P50, p.P99, p.Offered, p.Unknown
	var answered int
	for _, op := range ops {
		if at := time.Duration(op.Invoke); at >= from && at < to && answeredHTTP(op) {
			answered++
		}
	}
	r.Goodput = float64(answered) / (to - from).Seconds()
}

// answeredHTTP reports whether inventory decided op and said so: a reply
// with one of the statuses that carry a decision. A dial failure never
// reached it, and a timeout or a 503 carries none.
func answeredHTTP(op history.Op) bool {
	if op.Result == history.OK {
		return true
	}
	if op.Result != history.Fail {
		return false
	}
	for _, status := range []string{"404 ", "409 ", "429 "} {
		if strings.HasPrefix(op.Err, status) {
			return true
		}
	}
	return false
}

func records(run bench.Run) Records {
	logged := make(map[string]bool, len(run.Decisions))
	for _, d := range run.Decisions {
		logged[d.Key] = true
	}
	r := Records{Sent: len(run.History), Logged: len(run.Decisions)}
	for _, op := range run.History {
		if answeredHTTP(op) {
			r.Answered++
			if !logged[op.Key] {
				r.AnsweredUnlogged++
			}
			continue
		}
		r.Undecided++
		if logged[op.Key] {
			r.UndecidedLogged++
		}
	}
	r.EqualsSent = r.Logged == r.Sent
	return r
}

func therm(ctx context.Context) string {
	out, err := exec.CommandContext(ctx, "pmset", "-g", "therm").CombinedOutput()
	if err != nil {
		return "pmset: " + err.Error()
	}
	return strings.TrimSpace(string(out))
}

// pickRates applies the rule: the knee is the lowest pilot rate outside
// the SLO; "near" the highest pilot rate inside it below the knee, "below"
// the highest pilot rate at or under half the knee.
func pickRates(pilots []Result) (below, near, knee float64, err error) {
	for _, p := range pilots {
		if p.P99 > sloP99 || p.Goodput < sloGoodput*p.Offered {
			knee = p.Rate
			break
		}
		near = p.Rate
	}
	if knee == 0 {
		return 0, 0, 0, errors.New("no pilot rate reached the knee: raise -pilot")
	}
	if near == 0 {
		return 0, 0, 0, errors.New("the lowest pilot rate is already past the knee: lower -pilot")
	}
	for _, p := range pilots {
		if p.Rate <= knee/2 {
			below = p.Rate
		}
	}
	if below == 0 || below == near {
		return 0, 0, 0, fmt.Errorf("pilot grid has no rate at or under half the knee (%g/s) below %g/s: refine -pilot", knee, near)
	}
	return below, near, knee, nil
}

func rotate(xs []string, k int) []string {
	k %= len(xs)
	return append(slices.Clone(xs[k:]), xs[:k]...)
}

// Stat is the median and range of one metric over a condition's runs.
type Stat struct {
	Median float64 `json:"median"`
	Min    float64 `json:"min"`
	Max    float64 `json:"max"`
}

func stat(xs []float64) Stat {
	s := slices.Sorted(slices.Values(xs))
	med := s[len(s)/2]
	if len(s)%2 == 0 {
		med = (s[len(s)/2-1] + s[len(s)/2]) / 2
	}
	return Stat{Median: med, Min: s[0], Max: s[len(s)-1]}
}

func (s Stat) spread() float64 { return s.Max - s.Min }

type Condition struct {
	Mode           string `json:"mode"`
	Runs           int    `json:"runs"`
	P50Ms          Stat   `json:"p50_ms"`
	P99Ms          Stat   `json:"p99_ms"`
	Goodput        Stat   `json:"goodput_per_s"`
	GeneratorCores Stat   `json:"generator_cores"`
	LogBytes       Stat   `json:"log_bytes"`
	LogBatches     Stat   `json:"log_batches"`
	// AnsweredUnlogged sums answered requests without a record over the
	// runs; RecordsEqualSent counts runs whose record count equals the
	// requests sent.
	AnsweredUnlogged int `json:"answered_without_record"`
	RecordsEqualSent int `json:"runs_records_equal_sent"`
	// Differs says, per metric, whether the rule finds a difference from
	// off: |median - median(off)| > max(spread, spread(off)).
	P99Differs     bool `json:"p99_differs_from_off"`
	GoodputDiffers bool `json:"goodput_differs_from_off"`
}

type RateSummary struct {
	Rate       float64     `json:"rate"`
	Conditions []Condition `json:"conditions"`
}

type CrashSummary struct {
	Mode             string `json:"mode"`
	Runs             int    `json:"runs"`
	Answered         int    `json:"answered"`
	AnsweredUnlogged int    `json:"answered_without_record"`
}

type Summary struct {
	Rule     string         `json:"rule"`
	Strategy string         `json:"strategy"`
	Stock    int            `json:"stock"`
	Duration time.Duration  `json:"duration_ns"`
	Warmup   time.Duration  `json:"warmup_ns"`
	Cooldown time.Duration  `json:"cooldown_ns"`
	Knee     float64        `json:"pilot_knee"`
	Below    float64        `json:"rate_below"`
	Near     float64        `json:"rate_near"`
	Pilot    []Result       `json:"pilot"`
	Rates    []RateSummary  `json:"rates"`
	Crashes  []CrashSummary `json:"crashes"`
	// Gate lists the modes that lost no record; Ship is the rule's choice.
	Passed []string `json:"passed_durability_gate"`
	Ship   string   `json:"ship"`
	Why    string   `json:"why"`
}

func summarise(c config, knee, below, near float64, pilots, measured, crashes []Result) Summary {
	s := Summary{
		Rule: "LEARNINGS.md, After Phase 6: what the decision log costs", Strategy: c.strategy, Stock: c.stock,
		Duration: c.duration, Warmup: c.warmup, Cooldown: c.cooldown, Knee: knee, Below: below, Near: near, Pilot: pilots,
	}
	lost := map[string]int{}
	for _, rate := range []float64{below, near} {
		rs := RateSummary{Rate: rate}
		for _, mode := range modes {
			cond := Condition{Mode: mode}
			var p50, p99, good, gen, bytes, batches []float64
			for _, r := range measured {
				if r.Rate != rate || r.Mode != mode {
					continue
				}
				cond.Runs++
				p50 = append(p50, msf(r.P50))
				p99 = append(p99, msf(r.P99))
				good = append(good, r.Goodput)
				gen = append(gen, r.GeneratorCores)
				bytes = append(bytes, float64(r.Log.Bytes))
				batches = append(batches, float64(r.Log.Batches))
				if mode != "off" {
					cond.AnsweredUnlogged += r.Records.AnsweredUnlogged
					if r.Records.EqualsSent {
						cond.RecordsEqualSent++
					}
				}
			}
			cond.P50Ms, cond.P99Ms, cond.Goodput = stat(p50), stat(p99), stat(good)
			cond.GeneratorCores, cond.LogBytes, cond.LogBatches = stat(gen), stat(bytes), stat(batches)
			lost[mode] += cond.AnsweredUnlogged
			rs.Conditions = append(rs.Conditions, cond)
		}
		off := rs.Conditions[0]
		for i := range rs.Conditions[1:] {
			cond := &rs.Conditions[i+1]
			cond.P99Differs = differs(cond.P99Ms, off.P99Ms)
			cond.GoodputDiffers = differs(cond.Goodput, off.Goodput)
		}
		s.Rates = append(s.Rates, rs)
	}
	for _, mode := range []string{"sync", "async"} {
		cs := CrashSummary{Mode: mode}
		for _, r := range crashes {
			if r.Mode == mode {
				cs.Runs++
				cs.Answered += r.Records.Answered
				cs.AnsweredUnlogged += r.Records.AnsweredUnlogged
			}
		}
		lost[mode] += cs.AnsweredUnlogged
		s.Crashes = append(s.Crashes, cs)
		if lost[mode] == 0 {
			s.Passed = append(s.Passed, mode)
		}
	}
	s.Ship, s.Why = choose(s, slices.Contains(s.Passed, "sync"), slices.Contains(s.Passed, "async"))
	return s
}

func differs(x, off Stat) bool {
	return math.Abs(x.Median-off.Median) > max(x.spread(), off.spread())
}

// choose applies the rule's last step.
func choose(s Summary, syncOK, asyncOK bool) (string, string) {
	costs := func(mode string) bool {
		for _, rs := range s.Rates {
			for _, c := range rs.Conditions {
				if c.Mode == mode && (c.P99Differs || c.GoodputDiffers) {
					return true
				}
			}
		}
		return false
	}
	nearP99 := func(mode string) float64 {
		for _, c := range s.Rates[len(s.Rates)-1].Conditions {
			if c.Mode == mode {
				return c.P99Ms.Median
			}
		}
		return math.Inf(1)
	}
	switch {
	case !syncOK && !asyncOK:
		return "none", "both modes lost an answered request's record"
	case !asyncOK:
		return "sync", "async lost records; sync ships at whatever cost it showed"
	case !syncOK:
		return "async", "sync lost records"
	case !costs("sync"):
		return "sync", "sync shows no difference from off at either rate"
	case !costs("async"):
		return "async", "sync differs from off and async does not"
	case nearP99("sync") <= nearP99("async"):
		return "sync", "both differ from off; sync has the lower median p99 at the near rate"
	default:
		return "async", "both differ from off; async has the lower median p99 at the near rate"
	}
}

func printSummary(s Summary) {
	fmt.Printf("\nknee %g/s (pilot, log off); below %g/s, near %g/s\n", s.Knee, s.Below, s.Near)
	for _, rs := range s.Rates {
		fmt.Printf("\n%g/s\n", rs.Rate)
		for _, c := range rs.Conditions {
			fmt.Printf("  %-5s p50 %s ms  p99 %s ms  goodput %s/s  gen %s cores  log %s bytes, %s batches  unlogged %d  differs p99=%v goodput=%v\n",
				c.Mode, fmtStat(c.P50Ms, "%.1f"), fmtStat(c.P99Ms, "%.1f"), fmtStat(c.Goodput, "%.0f"),
				fmtStat(c.GeneratorCores, "%.2f"), fmtStat(c.LogBytes, "%.0f"), fmtStat(c.LogBatches, "%.0f"),
				c.AnsweredUnlogged, c.P99Differs, c.GoodputDiffers)
		}
	}
	for _, c := range s.Crashes {
		fmt.Printf("crash %-5s %d runs: %d answered, %d without record\n", c.Mode, c.Runs, c.Answered, c.AnsweredUnlogged)
	}
	fmt.Printf("\npassed the durability gate: %v\nship: %s (%s)\n", s.Passed, s.Ship, s.Why)
}

func fmtStat(s Stat, f string) string {
	return fmt.Sprintf(f+" ["+f+"–"+f+"]", s.Median, s.Min, s.Max)
}

func msf(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }

func ms(d time.Duration) string { return fmt.Sprintf("%.1fms", msf(d)) }
