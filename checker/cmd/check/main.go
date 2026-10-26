// Command check verifies a history against a final state. It exits 0 when
// no invariant fails, 1 when one does, and 2 when it cannot decide.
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
	jsonOut := flag.String("json", "", "also write the report as JSON here")
	shown := flag.Int("show", 3, "violations to print per invariant")
	flag.Parse()

	opts := snapshot.Options{PaymentLedger: *payments, TTLElapsed: *ttlElapsed, StockIn: snapshot.StockSource(*stockIn)}
	rep, err := run(*histPath, *statePath, *pgURL, *redisAddr, opts)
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
	if !rep.Passed() {
		os.Exit(1)
	}
}

func run(histPath, statePath, pgURL, redisAddr string, opts snapshot.Options) (checker.Report, error) {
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
	return checker.Check(ops, state), nil
}
