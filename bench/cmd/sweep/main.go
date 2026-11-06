// Command sweep measures every inventory strategy across a range of
// open-loop arrival rates against one hot SKU and finds where each one's
// latency breaks.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/beriltatli/no-oversell/bench"
	"github.com/beriltatli/no-oversell/checker"
	"github.com/beriltatli/no-oversell/loadgen"
)

// transport is the pseudo-strategy that measures the apparatus alone.
const transport = "transport"

// SLO defines the knee. The measured p99s cluster either below ~25 ms or
// above ~600 ms, so any bound in between finds the same knees.
const (
	sloP99     = 100 * time.Millisecond
	sloGoodput = 0.95
)

type rep struct {
	Latency bench.Point     `json:"latency"`
	Summary loadgen.Summary `json:"summary"`
	// HostNoise is the CPU used outside the experiment while the
	// repetition ran, from cumulative CPU times sampled on either side.
	HostNoise bench.HostNoise  `json:"host_noise_during"`
	Counters  any              `json:"counters,omitempty"`
	Pool      *bench.PoolStats `json:"pool,omitempty"`
	// ContainerCPU is each container's CPU in cores, sampled once mid-run.
	ContainerCPU map[string]float64 `json:"container_cpu,omitempty"`
	// Contention is sampled only with -contention: the sampling queries are
	// load on the database being measured.
	Contention *bench.Contention `json:"contention,omitempty"`
	Verdict    map[string]string `json:"verdict,omitempty"`
	// Liveness is reported beside the verdict, never inside it.
	Liveness map[string]bench.Verdict `json:"liveness,omitempty"`
	Answers  *checker.Answers         `json:"answers,omitempty"`
}

type point struct {
	Rate float64 `json:"rate"`
	// Medians across repetitions, metric by metric.
	Goodput float64       `json:"goodput_per_s"`
	P50     time.Duration `json:"p50_ns"`
	P95     time.Duration `json:"p95_ns"`
	P99     time.Duration `json:"p99_ns"`
	Max     time.Duration `json:"max_ns"`
	// Spread of p99 across repetitions.
	P99Min time.Duration `json:"p99_min_ns"`
	P99Max time.Duration `json:"p99_max_ns"`
	// GeneratorCores is the highest across repetitions.
	GeneratorCores float64 `json:"generator_cores"`
	// HostNoise is the worst host CPU outside the experiment seen before
	// any kept repetition of this point; HostNoiseDuring the worst while one
	// ran.
	HostNoise       bench.HostNoise `json:"host_noise"`
	HostNoiseDuring bench.HostNoise `json:"host_noise_during"`
	CheckerPassed   bool            `json:"checker_passed_every_rep"`
	WithinSLO       bool            `json:"within_slo"`
	Reps            []rep           `json:"reps"`
	// Discarded repetitions keep their checker verdict and their history:
	// their latency is untrusted, a violation in them is not.
	Discarded []discarded `json:"discarded,omitempty"`
}

type discarded struct {
	Reason  string            `json:"reason"`
	Dir     string            `json:"dir"`
	Verdict map[string]string `json:"verdict,omitempty"`
}

type curve struct {
	Strategy string  `json:"strategy"`
	Points   []point `json:"points"`
	// Knee is the lowest rate outside the SLO; zero if none in the sweep.
	Knee float64 `json:"knee_rate"`
	// Sustained is the highest rate within the SLO below the knee.
	Sustained float64 `json:"sustained_rate"`
}

func main() {
	strategies := flag.String("strategies", "transport,naive,naive-serializable,pessimistic,optimistic,redis,redis-reconciled,buckets", "strategies to sweep")
	rates := flag.String("rates", "250,500,1000,2000,3000,4000,6000,8000,12000,16000", "arrival rates per second")
	duration := flag.Duration("duration", 8*time.Second, "arrival window per repetition")
	warmup := flag.Duration("warmup", 2*time.Second, "leading part of each window excluded from statistics")
	reps := flag.Int("reps", 3, "repetitions per point")
	buckets := flag.Int("buckets", 8, "buckets for the buckets strategy")
	allowNoise := flag.Bool("allow-noisy-host", false, "measure even when other processes use the host's CPU")
	contention := flag.Bool("contention", false, "sample open transactions and lock waiters in Postgres during each repetition")
	quietWait := flag.Duration("quiet-wait", 30*time.Minute, "how long to wait for a busy host to quiet down before giving up")
	dir := flag.String("dir", "phase2/sweep", "directory under results/ for one file per strategy")
	force := flag.Bool("force", false, "re-measure strategies that already have a result file")
	flag.Parse()

	s := sweep{rates: parseRates(*rates), duration: *duration, warmup: *warmup, reps: *reps, buckets: *buckets, allowNoise: *allowNoise, quietWait: *quietWait, contention: *contention}
	if err := s.run(strings.Split(*strategies, ","), *dir, *force); err != nil {
		fmt.Fprintln(os.Stderr, "sweep:", err)
		os.Exit(1)
	}
}

type sweep struct {
	h          *bench.Harness
	rates      []float64
	duration   time.Duration
	warmup     time.Duration
	reps       int
	buckets    int
	allowNoise bool
	quietWait  time.Duration
	contention bool
}

func (s *sweep) run(strategies []string, dir string, force bool) error {
	ctx := context.Background()
	h, err := bench.New(ctx)
	if err != nil {
		return err
	}
	defer h.Close()
	s.h = h

	env, err := h.Environment(ctx)
	if err != nil {
		return err
	}
	for _, strategy := range strategies {
		// One file per strategy, so an interrupted sweep resumes where it
		// stopped instead of starting over.
		file := filepath.Join(dir, strategy+".json")
		if _, err := os.Stat(filepath.Join(h.Root, "results", file)); err == nil && !force {
			fmt.Printf("%-19s already measured in results/%s, skipping\n", strategy, file)
			continue
		}
		if strategy != transport {
			if err := h.UseStrategy(ctx, strategy); err != nil {
				return err
			}
		}
		c := curve{Strategy: strategy}
		outside := 0
		for _, rate := range s.rates {
			// Two consecutive points outside the SLO: the curve has broken,
			// and higher rates only queue more timeouts.
			if outside == 2 {
				break
			}
			p, err := s.point(ctx, strategy, rate)
			if err != nil {
				return err
			}
			c.Points = append(c.Points, p)
			if p.WithinSLO {
				outside = 0
				if c.Knee == 0 {
					c.Sustained = rate
				}
			} else {
				outside++
				if c.Knee == 0 {
					c.Knee = rate
				}
			}
			fmt.Printf("%-19s %6.0f/s  goodput %7.0f/s  p50 %9s  p95 %9s  p99 %9s (%s..%s)  max %9s  gen %.2f cores  host %.2f cores  %s\n",
				strategy, rate, p.Goodput, ms(p.P50), ms(p.P95), ms(p.P99), ms(p.P99Min), ms(p.P99Max), ms(p.Max),
				p.GeneratorCores, p.HostNoiseDuring.Cores, verdict(strategy, p))
		}
		fmt.Printf("%-19s knee at %.0f/s, sustained %.0f/s\n\n", strategy, c.Knee, c.Sustained)
		if err := s.write(file, env, c); err != nil {
			return err
		}
	}
	return nil
}

func (s *sweep) write(file string, env bench.Environment, c curve) error {
	return s.h.WriteResult(file, map[string]any{
		"environment":       env,
		"duration_ns":       s.duration,
		"warmup_ns":         s.warmup,
		"repetitions":       s.reps,
		"buckets":           s.buckets,
		"stock":             "one SKU, initial stock equal to the number of arrivals, so no run sells out",
		"knee_rule":         fmt.Sprintf("lowest rate where median goodput < %.0f%% of offered or median p99 > %v", 100*sloGoodput, sloP99),
		"generator_ceiling": "a point is flagged if the generator used more than 4 cores (half the host)",
		"host_noise_limit":  fmt.Sprintf("refuse to measure while processes outside the experiment use more than %.1f cores", bench.NoiseLimit),
		"paused_host_rule":  fmt.Sprintf("a repetition is discarded and repeated if any request left more than %v after its intended time", bench.MaxSendLag),
		"busy_host_rule":    fmt.Sprintf("a repetition is discarded and repeated if processes outside the experiment used more than %.1f cores while it ran", bench.NoiseLimit),
		"curve":             c,
	})
}

func (s *sweep) point(ctx context.Context, strategy string, rate float64) (point, error) {
	p := point{Rate: rate, CheckerPassed: true}
	count := int(rate * s.duration.Seconds())
	guard := bench.Guard{QuietWait: s.quietWait, AllowNoise: s.allowNoise}
	for i := range s.reps {
		attempts := map[int]rep{}
		dirs := map[int]string{}
		kept, host, thrown, err := guard.Keep(ctx, func(attempt int) (time.Duration, error) {
			cfg := loadgen.Config{
				URL: s.h.ServiceURL, SKU: "hot-1", Rate: rate, Count: count,
				Timeout: 5 * time.Second, MaxConns: 512,
				KeyPrefix: fmt.Sprintf("sweep-%s-%.0f-%d-", strategy, rate, i),
			}
			dir := fmt.Sprintf("sweep/%s/%.0f/%d", strategy, rate, i)
			if attempt > 0 {
				dir += fmt.Sprintf("-retry%d", attempt)
			}
			dirs[attempt] = dir
			r, err := s.rep(ctx, strategy, cfg, dir)
			attempts[attempt] = r
			return r.Summary.SendLagMax, err
		})
		for attempt, why := range thrown {
			p.Discarded = append(p.Discarded, discarded{Reason: why, Dir: dirs[attempt], Verdict: attempts[attempt].Verdict})
			fmt.Printf("%-19s %6.0f/s  rep %d discarded: %s\n", strategy, rate, i, why)
		}
		for _, r := range attempts {
			for _, status := range r.Verdict {
				if status == string(checker.Fail) {
					p.CheckerPassed = false
				}
			}
		}
		if err != nil {
			return p, fmt.Errorf("%s at %.0f/s: %w", strategy, rate, err)
		}
		r := attempts[kept]
		r.HostNoise = host.During
		if host.Before.Cores > p.HostNoise.Cores {
			p.HostNoise = host.Before
		}
		if host.During.Cores > p.HostNoiseDuring.Cores {
			p.HostNoiseDuring = host.During
		}
		p.GeneratorCores = max(p.GeneratorCores, r.Summary.GeneratorCores)
		p.Reps = append(p.Reps, r)
	}
	pick := func(f func(bench.Point) time.Duration) time.Duration {
		var v []time.Duration
		for _, r := range p.Reps {
			v = append(v, f(r.Latency))
		}
		slices.Sort(v)
		return v[len(v)/2]
	}
	p.P50 = pick(func(l bench.Point) time.Duration { return l.P50 })
	p.P95 = pick(func(l bench.Point) time.Duration { return l.P95 })
	p.P99 = pick(func(l bench.Point) time.Duration { return l.P99 })
	p.Max = pick(func(l bench.Point) time.Duration { return l.Max })
	p.P99Min, p.P99Max = p.Reps[0].Latency.P99, p.Reps[0].Latency.P99
	var goodputs []float64
	for _, r := range p.Reps {
		p.P99Min = min(p.P99Min, r.Latency.P99)
		p.P99Max = max(p.P99Max, r.Latency.P99)
		goodputs = append(goodputs, r.Latency.Goodput)
	}
	slices.Sort(goodputs)
	p.Goodput = goodputs[len(goodputs)/2]
	p.WithinSLO = p.Goodput >= sloGoodput*rate && p.P99 <= sloP99
	return p, nil
}

// rep runs one attempt. A discarded attempt's checker verdict still counts:
// noise makes latency untrustworthy, not a verdict.
func (s *sweep) rep(ctx context.Context, strategy string, cfg loadgen.Config, dir string) (rep, error) {
	if strategy == transport {
		sum, ops, err := s.h.Transport(ctx, cfg, dir)
		return rep{Latency: bench.Measure(ops, s.warmup, s.duration), Summary: sum}, err
	}
	// Stock never runs out during a sweep: every arrival stays on the
	// purchase path of the one hot row, instead of turning into a cheap
	// sold-out answer after unit 500.
	stock := bench.Stock{SKU: cfg.SKU, Initial: cfg.Count, PriceCents: 4999, Buckets: s.buckets}
	if err := s.h.Reset(ctx, stock); err != nil {
		return rep{}, err
	}
	// Which container is saturated at the knee is sampled, not guessed:
	// once, halfway through the measured window.
	var cpu map[string]float64
	during := bench.SampleContainerCPU(s.warmup+(s.duration-s.warmup)/2, &cpu)
	var c bench.Contention
	if s.contention {
		during = bench.Both(during, s.h.SampleContention(s.warmup, s.duration, 20*time.Millisecond, &c))
	}
	run, err := s.h.Execute(ctx, strategy, cfg, bench.Generator{}, during, dir)
	if err != nil {
		return rep{}, err
	}
	r := rep{Latency: bench.Measure(run.History, s.warmup, s.duration), Summary: run.Summary,
		Counters: run.Counters, Pool: &run.Pool, ContainerCPU: cpu, Verdict: map[string]string{},
		Liveness: run.Liveness, Answers: run.Answers}
	if s.contention {
		r.Contention = &c
	}
	for _, res := range run.Report.Results {
		r.Verdict[res.Invariant] = string(res.Status)
	}
	return r, nil
}

func verdict(strategy string, p point) string {
	var parts []string
	if p.GeneratorCores > 4 {
		parts = append(parts, "GENERATOR-BOUND")
	}
	for _, n := range []bench.HostNoise{p.HostNoise, p.HostNoiseDuring} {
		if n.Cores > bench.NoiseLimit {
			parts = append(parts, fmt.Sprintf("NOISY-HOST(%.1f cores, %s)", n.Cores, n.Top))
			break
		}
	}
	switch {
	case strategy == transport:
		parts = append(parts, "no store, not checked")
	case p.CheckerPassed:
		parts = append(parts, "checker PASS")
	default:
		parts = append(parts, "checker FAIL")
	}
	return strings.Join(parts, "  ")
}

func parseRates(s string) []float64 {
	var rates []float64
	for _, f := range strings.Split(s, ",") {
		r, err := strconv.ParseFloat(strings.TrimSpace(f), 64)
		if err != nil {
			fmt.Fprintln(os.Stderr, "bad rate:", f)
			os.Exit(2)
		}
		rates = append(rates, r)
	}
	return rates
}

func ms(d time.Duration) string { return fmt.Sprintf("%.1fms", float64(d)/1e6) }
