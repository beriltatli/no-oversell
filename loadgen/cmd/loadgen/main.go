// Command loadgen runs one open-loop purchase run and writes its history.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"time"

	"github.com/beriltatli/no-oversell/checker/history"
	"github.com/beriltatli/no-oversell/loadgen"
)

func main() {
	var cfg loadgen.Config
	flag.StringVar(&cfg.URL, "url", "http://127.0.0.1:8081", "service base URL")
	flag.StringVar(&cfg.SKU, "sku", "flash-1", "SKU to buy")
	flag.Float64Var(&cfg.Rate, "rate", 1000, "arrivals per second")
	flag.IntVar(&cfg.Count, "n", 10000, "number of purchases")
	flag.DurationVar(&cfg.Timeout, "timeout", 5*time.Second, "per-request timeout, recorded as unknown")
	flag.IntVar(&cfg.MaxConns, "max-conns", 256, "HTTP connections to the service")
	flag.StringVar(&cfg.KeyPrefix, "key-prefix", fmt.Sprintf("r%d-", time.Now().Unix()), "idempotency key prefix")
	out := flag.String("out", "history.jsonl", "history file to write")
	flag.Parse()

	if err := run(cfg, *out); err != nil {
		fmt.Fprintln(os.Stderr, "loadgen:", err)
		os.Exit(1)
	}
}

func run(cfg loadgen.Config, out string) error {
	f, err := os.Create(out)
	if err != nil {
		return err
	}
	defer f.Close()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	sum, err := loadgen.Run(ctx, cfg, history.NewRecorder(f, time.Now()))
	if err != nil {
		return err
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	return enc.Encode(sum)
}
