//go:build integration

package integration

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/beriltatli/no-oversell/bench"
	"github.com/beriltatli/no-oversell/checker"
	"github.com/beriltatli/no-oversell/loadgen"
)

const (
	sku        = "flash-1"
	initial    = 500
	priceCents = 4999
	buckets    = 8
)

var harness *bench.Harness

func TestMain(m *testing.M) {
	ctx := context.Background()
	h, err := bench.New(ctx)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	harness = h
	code := m.Run()
	h.Close()
	os.Exit(code)
}

func flashSale() bench.Stock {
	return bench.Stock{SKU: sku, Initial: initial, PriceCents: priceCents, Buckets: buckets}
}

// flashLoads is the load every strategy faces for correctness: two runs at
// a rate this machine sustains, then the brief's shape, 50,000 purchases
// arriving within one second.
func flashLoads(name string) []loadgen.Config {
	var loads []loadgen.Config
	for i := range 3 {
		cfg := loadgen.Config{
			URL: harness.ServiceURL, SKU: sku, Rate: 2000, Count: 5000,
			Timeout: 5 * time.Second, MaxConns: 256, KeyPrefix: fmt.Sprintf("%s-%d-", name, i),
		}
		if i == 2 {
			cfg.Rate, cfg.Count = 50000, 50000
		}
		loads = append(loads, cfg)
	}
	return loads
}

func useStrategy(t *testing.T, strategy string) {
	t.Helper()
	if err := harness.UseStrategy(context.Background(), strategy); err != nil {
		t.Fatal(err)
	}
}

func execute(t *testing.T, strategy string, stock bench.Stock, cfg loadgen.Config, gen bench.Generator,
	during func(context.Context) error) bench.Run {
	t.Helper()
	ctx := context.Background()
	if err := harness.Reset(ctx, stock); err != nil {
		t.Fatal(err)
	}
	dir := strings.ReplaceAll(t.Name(), "/", "_") + "/" + strings.TrimSuffix(cfg.KeyPrefix, "-")
	r, err := harness.Execute(ctx, strategy, cfg, gen, during, dir)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func failing(rep checker.Report) []string {
	var names []string
	for _, res := range slices.Concat(rep.Results, rep.EventLog) {
		if res.Status == checker.Fail {
			names = append(names, res.Invariant)
		}
	}
	return names
}

func reportText(rep checker.Report) string {
	var buf bytes.Buffer
	rep.WriteText(&buf, 1)
	return buf.String()
}

func environment(t *testing.T) bench.Environment {
	t.Helper()
	env, err := harness.Environment(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return env
}

func writeResult(t *testing.T, name string, v any) {
	t.Helper()
	if err := harness.WriteResult(name, v); errors.Is(err, bench.ErrEarlierPhase) {
		t.Logf("result not saved: %v", err)
	} else if err != nil {
		t.Fatal(err)
	}
}

// writeAll writes a result gathered over subtests only if all want of them
// ran and passed. A -run filter for one subtest, or a failure, leaves it
// partial, and a partial file would replace the full one.
func writeAll(t *testing.T, name string, ran, want int, v any) {
	t.Helper()
	if t.Failed() || ran != want {
		t.Logf("%s not written: %d of %d subtests ran, failed=%v", name, ran, want, t.Failed())
		return
	}
	writeResult(t, name, v)
}
