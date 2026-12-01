// Package readme renders README.md and its plot from results/. Every number
// in the README is read here from a file a measurement wrote; the template
// states none of its own, which TestTemplateStatesNoNumbers enforces.
package readme

import (
	"encoding/json"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"time"
)

// The decoders below name only the fields the README reads. They are not
// shared with bench/cmd: the README reads the files as written, the way a
// reviewer would.

type verdict map[string]struct {
	Status     string `json:"status"`
	Violations int    `json:"violations"`
}

// failed lists the invariants that failed, in a stable order.
func (v verdict) failed() []string {
	var names []string
	for name, r := range v {
		if r.Status == "FAIL" {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	return names
}

func (v verdict) violations() int {
	var n int
	for _, r := range v {
		n += r.Violations
	}
	return n
}

type ops struct {
	Total              int `json:"total"`
	OK                 int `json:"ok"`
	Fail               int `json:"fail"`
	Unknown            int `json:"unknown"`
	UnknownHappened    int `json:"unknown_happened"`
	UnknownNotHappened int `json:"unknown_not_happened"`
}

type loadConfig struct {
	Rate    float64       `json:"Rate"`
	Count   int           `json:"Count"`
	Timeout time.Duration `json:"Timeout"`
}

type latency struct {
	From    time.Duration `json:"from_ns"`
	To      time.Duration `json:"to_ns"`
	Offered float64       `json:"offered_per_s"`
	Goodput float64       `json:"goodput_per_s"`
	Unknown int           `json:"unknown"`
	P50     time.Duration `json:"p50_ns"`
	P99     time.Duration `json:"p99_ns"`
	Max     time.Duration `json:"max_ns"`
}

type environment struct {
	Host       string            `json:"host"`
	DockerVM   string            `json:"docker_vm"`
	Containers map[string]string `json:"containers"`
	PoolSize   string            `json:"inventory_pool_max_conns"`
	Generator  string            `json:"generator"`
}

type stock struct {
	Initial    int   `json:"Initial"`
	PriceCents int64 `json:"PriceCents"`
	Buckets    int   `json:"Buckets"`
}

type naiveOversell struct {
	Initial int `json:"initial"`
	Runs    []struct {
		Load        loadConfig `json:"load"`
		Verdict     verdict    `json:"verdict"`
		Confirmed   int        `json:"confirmed_orders"`
		LostUpdates int        `json:"lost_update_witnesses"`
	} `json:"runs"`
}

type answers struct {
	Total            int           `json:"total"`
	Unknown          int           `json:"unknown"`
	P99              time.Duration `json:"p99_ns"`
	P99Unbounded     bool          `json:"p99_unbounded"`
	SoldOutWithStock int           `json:"sold_out_with_stock"`
	Unlogged         int           `json:"sold_out_unlogged"`
	Unsold           int           `json:"unsold_with_demand"`
}

type correctness struct {
	Stock    stock `json:"stock"`
	Liveness struct {
		MaxUnknownFraction float64       `json:"max_unknown_fraction"`
		LatencyBound       time.Duration `json:"latency_bound_ns"`
	} `json:"liveness_config"`
	Runs map[string][]struct {
		Load      loadConfig `json:"load"`
		Ops       ops        `json:"ops"`
		Verdict   verdict    `json:"verdict"`
		Liveness  verdict    `json:"liveness"`
		Answers   *answers   `json:"answers"`
		RetryRate float64    `json:"retry_rate"`
		Counters  struct {
			Attempts  int `json:"attempts"`
			Conflicts int `json:"conflicts"`
			Exhausted int `json:"exhausted"`
			Stranded  int `json:"stranded"`
		} `json:"counters"`
	} `json:"runs"`
}

type coRun struct {
	Latency latency `json:"latency"`
	Run     struct {
		Load    loadConfig `json:"load"`
		Summary struct {
			GeneratorCores float64 `json:"generator_cores"`
		} `json:"summary"`
	} `json:"run"`
}

type coordinatedOmission struct {
	Strategy string        `json:"strategy"`
	Stall    string        `json:"stall"`
	Warmup   time.Duration `json:"warmup_ns"`
	Users    int           `json:"-"`
	Closed   coRun         `json:"closed_loop"`
	Open     coRun         `json:"open_loop"`
}

type dualWriteRun struct {
	Load    loadConfig `json:"load"`
	Ops     ops        `json:"ops"`
	Verdict verdict    `json:"verdict"`
}

type dualWrite struct {
	Stall        string       `json:"stall"`
	UnitsMissing int          `json:"units_missing"`
	Interval     string       `json:"reconcile_interval"`
	Run          dualWriteRun `json:"run"`
}

type sagaRun struct {
	Ops      ops                    `json:"ops"`
	Verdict  verdict                `json:"verdict"`
	EventLog verdict                `json:"event_log"`
	Restarts map[string]int         `json:"restarts"`
	Absorbed map[string]int         `json:"duplicates_absorbed"`
	Crashes  []struct{ Key string } `json:"crashes"`
}

type crashAfterCommit struct {
	Recovered map[string]struct {
		Created   time.Time `json:"created"`
		Published time.Time `json:"published"`
	} `json:"recovered_by_outbox"`
	Run sagaRun `json:"run"`
}

type duplicateDelivery struct {
	Run sagaRun `json:"run"`
}

type chaosMatrix struct {
	Baseline struct {
		Decline   float64       `json:"payment_decline_rate"`
		Ambiguous float64       `json:"payment_ambiguous_rate"`
		TTL       time.Duration `json:"reservation_ttl_ns"`
	} `json:"baseline"`
	Scenarios []struct {
		Name        string `json:"name"`
		Description string `json:"description"`
	} `json:"scenarios"`
	Cells       []chaosCell `json:"cells"`
	Stock       stock       `json:"stock"`
	Environment environment `json:"environment"`
}

type chaosCell struct {
	Strategy string `json:"strategy"`
	Scenario struct {
		Name string `json:"name"`
	} `json:"scenario"`
	Load       loadConfig `json:"load"`
	Verdict    verdict    `json:"verdict"`
	EventLog   verdict    `json:"event_log"`
	Ops        ops        `json:"ops"`
	Violations map[string]struct {
		Kind   string `json:"kind"`
		Detail string `json:"detail"`
	} `json:"violations"`
}

type sweepPoint struct {
	Rate           float64       `json:"rate"`
	Goodput        float64       `json:"goodput_per_s"`
	P50            time.Duration `json:"p50_ns"`
	P99            time.Duration `json:"p99_ns"`
	P99Min         time.Duration `json:"p99_min_ns"`
	P99Max         time.Duration `json:"p99_max_ns"`
	Max            time.Duration `json:"max_ns"`
	GeneratorCores float64       `json:"generator_cores"`
	CheckerPassed  bool          `json:"checker_passed_every_rep"`
	WithinSLO      bool          `json:"within_slo"`
	// Discarded repetitions keep their verdicts: a run thrown away for a
	// busy host still showed what the system did.
	Discarded []struct {
		Verdict map[string]string `json:"verdict"`
	} `json:"discarded"`
}

type sweep struct {
	Buckets     int           `json:"buckets"`
	Duration    time.Duration `json:"duration_ns"`
	Warmup      time.Duration `json:"warmup_ns"`
	Repetitions int           `json:"repetitions"`
	KneeRule    string        `json:"knee_rule"`
	Environment environment   `json:"environment"`
	Curve       struct {
		Strategy  string       `json:"strategy"`
		Points    []sweepPoint `json:"points"`
		Knee      float64      `json:"knee_rate"`
		Sustained float64      `json:"sustained_rate"`
	} `json:"curve"`
}

type flashSale struct {
	Strategy string        `json:"strategy"`
	Crowd    int           `json:"crowd"`
	Initial  int           `json:"initial"`
	Window   time.Duration `json:"window_ns"`
	Reps     []struct {
		Summary struct {
			GeneratorCores float64 `json:"generator_cores"`
		} `json:"summary"`
		Load         latency            `json:"latency"`
		Sold         int                `json:"units_sold"`
		SoldOutAfter time.Duration      `json:"sold_out_after_ns"`
		Verdict      verdict            `json:"verdict"`
		ContainerCPU map[string]float64 `json:"container_cpu"`
	} `json:"reps"`
}

type stranded struct {
	Strategy      string  `json:"strategy"`
	Buckets       int     `json:"buckets"`
	Buyers        int     `json:"buyers"`
	BuyersPerUnit float64 `json:"buyers_per_unit"`
	Initial       int     `json:"initial"`
	Rate          float64 `json:"rate"`
	Reps          []struct {
		Summary struct {
			Fail int `json:"fail"`
		} `json:"summary"`
		Sold     int     `json:"units_sold"`
		Unsold   int     `json:"units_unsold"`
		Stranded int     `json:"stranded_answers"`
		Verdict  verdict `json:"verdict"`
	} `json:"reps"`
}

type sagaSweep struct {
	Strategy    string        `json:"strategy"`
	Duration    time.Duration `json:"duration_ns"`
	Warmup      time.Duration `json:"warmup_ns"`
	Repetitions int           `json:"repetitions"`
	Knee        float64       `json:"knee_rate"`
	Sustained   float64       `json:"sustained_rate"`
	Faults      struct {
		TTL time.Duration `json:"reservation_ttl_ns"`
	} `json:"faults"`
	Points []struct {
		Rate      float64       `json:"rate"`
		Goodput   float64       `json:"goodput_per_s"`
		P99       time.Duration `json:"p99_ns"`
		WithinSLO bool          `json:"within_slo"`
		Reps      []struct {
			Verdict      verdict            `json:"verdict"`
			ContainerCPU map[string]float64 `json:"container_cpu"`
		} `json:"reps"`
	} `json:"points"`
}

// sagaBurst is the flash-sale crowd sent through the whole saga, with or
// without the gateway's sold-out gate in front of it.
type sagaBurst struct {
	Strategy string        `json:"strategy"`
	Crowd    int           `json:"crowd"`
	Initial  int           `json:"initial"`
	Window   time.Duration `json:"window_ns"`
	Reps     []struct {
		Sold         int           `json:"units_sold"`
		Orders       int           `json:"orders_created"`
		SoldOutAfter time.Duration `json:"sold_out_after_ns"`
		Answers      struct {
			Unknown   int           `json:"unknown"`
			P99       time.Duration `json:"p99_ns"`
			WithStock int           `json:"sold_out_with_stock"`
		} `json:"answers"`
		Verdict  verdict `json:"verdict"`
		EventLog verdict `json:"event_log"`
	} `json:"reps"`
}

// results is every file the README draws on, decoded.
type results struct {
	naive   naiveOversell
	correct correctness
	// live is the correctness runs repeated once inventory logged its
	// sold-out decisions, the only ones with a liveness verdict.
	live       correctness
	co         coordinatedOmission
	dualWrite  dualWrite
	reconciled dualWrite
	crash      crashAfterCommit
	duplicates duplicateDelivery
	chaos      chaosMatrix
	// naiveReruns repeat the naive cells that passed in the matrix.
	naiveReruns []chaosCell
	sweeps      map[string]sweep
	flash       map[string]flashSale
	stranded    []stranded
	saga        map[string]sagaSweep
	burst       map[string]sagaBurst
	burstGated  map[string]sagaBurst
	// power is the power source each result file under the chaos and
	// benchmark phases recorded, for the files that record one.
	power []string
}

func readResults(root string) (*results, error) {
	r := &results{}
	files := []struct {
		path string
		into any
	}{
		{"phase1/naive_oversell.json", &r.naive},
		{"phase2/correctness.json", &r.correct},
		{"phase6/correctness_sync_decision_log.json", &r.live},
		{"phase2/coordinated_omission.json", &r.co},
		{"phase2/redis_dual_write.json", &r.dualWrite},
		{"phase4/redis_reconciled.json", &r.reconciled},
		{"phase3/crash_after_commit.json", &r.crash},
		{"phase3/duplicate_delivery.json", &r.duplicates},
		{"phase4/chaos_matrix.json", &r.chaos},
	}
	for _, f := range files {
		if err := decode(filepath.Join(root, "results", f.path), f.into); err != nil {
			return nil, err
		}
	}
	reruns, err := filepath.Glob(filepath.Join(root, "results/phase4/naive-reruns/*/naive/*.json"))
	if err != nil {
		return nil, err
	}
	slices.Sort(reruns)
	for _, p := range reruns {
		var c chaosCell
		if err := decode(p, &c); err != nil {
			return nil, err
		}
		r.naiveReruns = append(r.naiveReruns, c)
	}
	if r.co.Users, err = closedLoopUsers(filepath.Join(root, "results/phase2/coordinated_omission.json")); err != nil {
		return nil, err
	}
	if r.sweeps, err = decodeDir[sweep](root, "phase5/sweep", func(s sweep) string { return s.Curve.Strategy }); err != nil {
		return nil, err
	}
	if r.flash, err = decodeDir[flashSale](root, "phase5/flashsale", func(f flashSale) string { return f.Strategy }); err != nil {
		return nil, err
	}
	if r.saga, err = decodeDir[sagaSweep](root, "phase5/saga", func(s sagaSweep) string { return s.Strategy }); err != nil {
		return nil, err
	}
	burstName := func(s sagaBurst) string { return s.Strategy }
	if r.burst, err = decodeDir[sagaBurst](root, "phase6/sagaburst", burstName); err != nil {
		return nil, err
	}
	if r.burstGated, err = decodeDir[sagaBurst](root, "phase6/sagaburst-gate", burstName); err != nil {
		return nil, err
	}
	if r.power, err = powerSources(root, "phase4", "phase5", "phase6"); err != nil {
		return nil, err
	}
	byName, err := decodeDir[stranded](root, "phase5/stranded", func(s stranded) string {
		return fmt.Sprintf("%s/%d/%g", s.Strategy, s.Buckets, s.BuyersPerUnit)
	})
	if err != nil {
		return nil, err
	}
	for _, s := range byName {
		r.stranded = append(r.stranded, s)
	}
	slices.SortFunc(r.stranded, func(a, b stranded) int {
		if a.Buckets != b.Buckets {
			return a.Buckets - b.Buckets
		}
		return int(a.BuyersPerUnit*10 - b.BuyersPerUnit*10)
	})
	return r, nil
}

// powerSources reads the power source recorded in every result file under
// the given phases, skipping files that record none.
func powerSources(root string, phases ...string) ([]string, error) {
	var out []string
	for _, phase := range phases {
		err := filepath.WalkDir(filepath.Join(root, "results", phase), func(p string, e fs.DirEntry, err error) error {
			if err != nil || e.IsDir() || filepath.Ext(p) != ".json" {
				return err
			}
			var v struct {
				Provenance struct {
					Power string `json:"power"`
				} `json:"provenance"`
			}
			if err := decode(p, &v); err != nil {
				return err
			}
			if v.Provenance.Power != "" {
				out = append(out, v.Provenance.Power)
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}

// closedLoopUsers reads the closed-loop generator's user count, which the
// file stores beside the two runs rather than inside either.
func closedLoopUsers(path string) (int, error) {
	var v struct {
		Closed struct {
			Users int `json:"users"`
		} `json:"closed_loop"`
	}
	err := decode(path, &v)
	return v.Closed.Users, err
}

func decode(path string, into any) error {
	b, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	if err := json.Unmarshal(b, into); err != nil {
		return fmt.Errorf("%s: %w", path, err)
	}
	return nil
}

// decodeDir decodes every JSON file directly inside results/dir, keyed by
// name. Two files with one name is an error: the README would otherwise
// pick one of them silently.
func decodeDir[T any](root, dir string, name func(T) string) (map[string]T, error) {
	paths, err := filepath.Glob(filepath.Join(root, "results", dir, "*.json"))
	if err != nil {
		return nil, err
	}
	if len(paths) == 0 {
		return nil, fmt.Errorf("no results in results/%s", dir)
	}
	out := make(map[string]T, len(paths))
	for _, p := range paths {
		var v T
		if err := decode(p, &v); err != nil {
			return nil, err
		}
		n := name(v)
		if _, dup := out[n]; dup {
			return nil, fmt.Errorf("results/%s: two files for %q", dir, n)
		}
		out[n] = v
	}
	return out, nil
}
