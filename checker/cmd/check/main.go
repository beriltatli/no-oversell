// Command check verifies a history against a final state. It exits 0 when
// no invariant fails, 1 when one does, and 2 when it cannot decide. The
// liveness checks are printed beside the invariants and, unless -live is
// set, do not change the exit code; the event-log checks, given -events,
// do.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"

	"github.com/jackc/pgx/v5"
	"github.com/redis/go-redis/v9"

	"github.com/beriltatli/no-oversell/checker"
	"github.com/beriltatli/no-oversell/checker/history"
	"github.com/beriltatli/no-oversell/checker/snapshot"
)

func main() {
	histPath := flag.String("history", "history.jsonl", "history file")
	statePath := flag.String("state", "", "final state JSON; if empty, read from -pg")
	pgURL := flag.String("pg", "postgres://shop:shop@127.0.0.1:55432/shop?sslmode=disable", "Postgres to snapshot")
	payments := flag.Bool("payments", false, "the system under test keeps a payment ledger")
	ttlElapsed := flag.Bool("ttl-elapsed", true, "the snapshot is taken after every reservation TTL expired")
	stockIn := flag.String("stock-in", "postgres", "where available stock lives: postgres, buckets or redis")
	redisAddr := flag.String("redis", "127.0.0.1:56379", "Redis to snapshot when -stock-in=redis")
	decisionsPath := flag.String("decisions", "", "decision log (JSON lines); if empty, sold-out answers are not checked against stock")
	eventsPath := flag.String("events", "", "inventory.events records (JSON lines); if empty, the event-log checks are skipped")
	maxUnknown := flag.Float64("max-unknown", checker.DefaultLiveness.MaxUnknownFraction, "largest fraction of requests that may end without a definite answer")
	bound := flag.Duration("p99-bound", checker.DefaultLiveness.LatencyBound, "p99 every run must stay under, from intended send time")
	live := flag.Bool("live", false, "a failed liveness check also exits 1")
	jsonOut := flag.String("json", "", "also write the report as JSON here")
	shown := flag.Int("show", 3, "violations to print per invariant")
	flag.Parse()

	opts := snapshot.Options{PaymentLedger: *payments, TTLElapsed: *ttlElapsed, StockIn: snapshot.StockSource(*stockIn)}
	cfg := checker.LivenessConfig{MaxUnknownFraction: *maxUnknown, LatencyBound: *bound}
	rep, err := run(*histPath, *statePath, *decisionsPath, *eventsPath, *pgURL, *redisAddr, opts, cfg)
	if err != nil {
		fmt.Fprintln(os.Stderr, "check:", err)
		os.Exit(2)
	}
	rep.WriteText(os.Stdout, *shown)
	if *jsonOut != "" {
		b, err := json.MarshalIndent(rep, "", "  ")
		if err == nil {
			err = os.WriteFile(*jsonOut, b, 0o644)
		}
		if err != nil {
			fmt.Fprintln(os.Stderr, "check:", err)
			os.Exit(2)
		}
	}
	if !rep.Passed() || (*live && !rep.LivenessPassed()) {
		os.Exit(1)
	}
}

func run(histPath, statePath, decisionsPath, eventsPath, pgURL, redisAddr string, opts snapshot.Options,
	cfg checker.LivenessConfig) (checker.Report, error) {
	f, err := os.Open(histPath)
	if err != nil {
		return checker.Report{}, err
	}
	defer f.Close()
	events, err := history.Read(f)
	if err != nil {
		return checker.Report{}, err
	}
	ops, err := history.Pair(events)
	if err != nil {
		return checker.Report{}, err
	}

	var state checker.State
	if statePath != "" {
		b, err := os.ReadFile(statePath)
		if err != nil {
			return checker.Report{}, err
		}
		if err := json.Unmarshal(b, &state); err != nil {
			return checker.Report{}, err
		}
	} else {
		ctx := context.Background()
		conn, err := pgx.Connect(ctx, pgURL)
		if err != nil {
			return checker.Report{}, err
		}
		defer conn.Close(ctx)
		rdb := redis.NewClient(&redis.Options{Addr: redisAddr})
		defer rdb.Close()
		if state, err = snapshot.Read(ctx, conn, rdb, opts); err != nil {
			return checker.Report{}, err
		}
	}
	var decisions []checker.Decision
	if decisionsPath != "" {
		if decisions, err = readLines[checker.Decision](decisionsPath); err != nil {
			return checker.Report{}, err
		}
	}
	var logged []checker.InventoryEvent
	if eventsPath != "" {
		if logged, err = readLines[checker.InventoryEvent](eventsPath); err != nil {
			return checker.Report{}, err
		}
	}
	rep := checker.Check(ops, state)
	checker.CheckLiveness(&rep, ops, state, decisions, cfg)
	checker.CheckEventLog(&rep, state, logged)
	return rep, nil
}

func readLines[T any](path string) ([]T, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	records := []T{}
	dec := json.NewDecoder(f)
	for dec.More() {
		var r T
		if err := dec.Decode(&r); err != nil {
			return nil, fmt.Errorf("%s: %w", path, err)
		}
		records = append(records, r)
	}
	return records, nil
}
