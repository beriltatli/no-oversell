//go:build integration

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/beriltatli/no-oversell/checker"
	"github.com/beriltatli/no-oversell/checker/history"
	"github.com/beriltatli/no-oversell/checker/pgsnapshot"
	"github.com/beriltatli/no-oversell/loadgen"
)

const (
	sku        = "flash-1"
	initial    = 500
	priceCents = 4999
)

var (
	pgURL        = envOr("NO_OVERSELL_PG", "postgres://shop:shop@127.0.0.1:55432/shop?sslmode=disable")
	inventoryURL = envOr("NO_OVERSELL_INVENTORY", "http://127.0.0.1:8081")
	resultsDir   = filepath.Join("..", "..", "results")
)

// run is one reset → load → snapshot → check cycle.
type run struct {
	Load    loadgen.Config     `json:"load"`
	Summary loadgen.Summary    `json:"summary"`
	Ops     checker.OpCounts   `json:"ops"`
	Verdict map[string]verdict `json:"verdict"`
	Report  checker.Report     `json:"-"`
	State   checker.State      `json:"-"`
}

// verdict is the compact per-invariant outcome kept in results/; the full
// report with every offending key stays beside the history in results/runs/.
type verdict struct {
	Status     checker.Status `json:"status"`
	Violations int            `json:"violations"`
}

func execute(t *testing.T, cfg loadgen.Config) run {
	t.Helper()
	ctx := context.Background()
	conn, err := pgx.Connect(ctx, pgURL)
	if err != nil {
		t.Fatalf("connect: %v (is the stack up? make up)", err)
	}
	defer conn.Close(ctx)
	if _, err := conn.Exec(ctx, `TRUNCATE orders; DELETE FROM stock;`); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, `INSERT INTO stock (sku, initial, available, price_cents) VALUES ($1, $2, $2, $3)`,
		sku, initial, priceCents); err != nil {
		t.Fatal(err)
	}

	dir := filepath.Join(resultsDir, "runs", t.Name())
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	f, err := os.Create(filepath.Join(dir, "history.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	sum, err := loadgen.Run(ctx, cfg, history.NewRecorder(f, time.Now()))
	if err != nil {
		t.Fatalf("load: %v", err)
	}

	if _, err := f.Seek(0, 0); err != nil {
		t.Fatal(err)
	}
	events, err := history.Read(f)
	if err != nil {
		t.Fatal(err)
	}
	ops, err := history.Pair(events)
	if err != nil {
		t.Fatal(err)
	}
	state, err := pgsnapshot.Read(ctx, conn, pgsnapshot.Options{PaymentLedger: false, TTLElapsed: true})
	if err != nil {
		t.Fatal(err)
	}
	rep := checker.Check(ops, state)
	full, err := json.MarshalIndent(rep, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "report.json"), full, 0o644); err != nil {
		t.Fatal(err)
	}
	r := run{Load: cfg, Summary: sum, Ops: rep.Ops, Verdict: map[string]verdict{}, Report: rep, State: state}
	for _, res := range rep.Results {
		r.Verdict[res.Invariant] = verdict{Status: res.Status, Violations: len(res.Violations)}
	}
	return r
}

func reportText(rep checker.Report) string {
	var buf bytes.Buffer
	rep.WriteText(&buf, 1)
	return buf.String()
}

// environment records the hardware and the limits every number was
// measured under, read from the running system rather than typed in.
type environment struct {
	Host       string            `json:"host"`
	DockerVM   string            `json:"docker_vm"`
	Containers map[string]string `json:"containers"`
	PoolSize   string            `json:"inventory_pool_max_conns"`
	Strategy   string            `json:"inventory_strategy"`
}

func readEnvironment(t *testing.T) environment {
	t.Helper()
	env := environment{
		Host:       strings.TrimSpace(sh(t, "sysctl", "-n", "machdep.cpu.brand_string")) + ", " + strings.TrimSpace(sh(t, "sysctl", "-n", "hw.memsize")) + " bytes",
		DockerVM:   strings.TrimSpace(sh(t, "docker", "info", "--format", "{{.NCPU}} cpus, {{.MemTotal}} bytes")),
		Containers: map[string]string{},
	}
	for _, c := range []string{"postgres", "inventory"} {
		name := "no-oversell-" + c + "-1"
		env.Containers[c] = strings.TrimSpace(sh(t, "docker", "inspect", "-f",
			"mem={{.HostConfig.Memory}} swap={{.HostConfig.MemorySwap}} nanocpus={{.HostConfig.NanoCpus}} image={{.Config.Image}}", name))
	}
	vars := sh(t, "docker", "inspect", "-f", "{{range .Config.Env}}{{println .}}{{end}}", "no-oversell-inventory-1")
	for _, line := range strings.Split(vars, "\n") {
		if v, ok := strings.CutPrefix(line, "POOL_MAX_CONNS="); ok {
			env.PoolSize = v
		}
		if v, ok := strings.CutPrefix(line, "STRATEGY="); ok {
			env.Strategy = v
		}
	}
	return env
}

func writeResult(t *testing.T, name string, v any) {
	t.Helper()
	path := filepath.Join(resultsDir, name)
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, append(b, '\n'), 0o644); err != nil {
		t.Fatal(err)
	}
}

func sh(t *testing.T, name string, args ...string) string {
	t.Helper()
	out, err := exec.Command(name, args...).Output()
	if err != nil {
		t.Fatalf("%s %v: %v", name, args, err)
	}
	return string(out)
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func keyPrefix(name string, i int) string {
	return fmt.Sprintf("%s-%d-", strings.ReplaceAll(name, "/", "-"), i)
}
