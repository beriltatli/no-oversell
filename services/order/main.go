// Command order runs the purchase saga: it accepts orders, sends inventory
// its commands through the outbox, applies inventory's answers, and calls
// the payment provider.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/beriltatli/no-oversell/bus"
	"github.com/beriltatli/no-oversell/crashpoint"
	"github.com/beriltatli/no-oversell/outbox"
	"github.com/beriltatli/no-oversell/saga"
)

type config struct {
	listenAddr     string
	databaseURL    string
	brokers        []string
	paymentURL     string
	paymentTimeout time.Duration
	paymentWorkers int
	crash          string
	duplicate      bool
}

func loadConfig() (config, error) {
	c := config{
		listenAddr:  envOr("LISTEN_ADDR", ":8080"),
		databaseURL: os.Getenv("DATABASE_URL"),
		brokers:     strings.Split(os.Getenv("BROKERS"), ","),
		paymentURL:  os.Getenv("PAYMENT_URL"),
		crash:       os.Getenv("CRASH_AFTER_COMMIT"),
		duplicate:   os.Getenv("DUPLICATE_PUBLISH") == "1",
	}
	if c.databaseURL == "" || c.brokers[0] == "" || c.paymentURL == "" {
		return c, errors.New("DATABASE_URL, BROKERS and PAYMENT_URL are required")
	}
	var err error
	if c.paymentTimeout, err = time.ParseDuration(envOr("PAYMENT_TIMEOUT", "1s")); err != nil {
		return c, fmt.Errorf("PAYMENT_TIMEOUT: %w", err)
	}
	if c.paymentWorkers, err = strconv.Atoi(envOr("PAYMENT_WORKERS", "16")); err != nil {
		return c, fmt.Errorf("PAYMENT_WORKERS: %w", err)
	}
	return c, nil
}

func main() {
	if len(os.Args) > 1 && os.Args[1] == "-healthcheck" {
		os.Exit(healthcheck())
	}
	if err := run(); err != nil {
		slog.Error("order exited", "err", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := loadConfig()
	if err != nil {
		return err
	}
	crash, err := crashpoint.Parse(cfg.crash)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	pool, err := pgxpool.New(ctx, cfg.databaseURL)
	if err != nil {
		return err
	}
	defer pool.Close()
	producer, err := kgo.NewClient(kgo.SeedBrokers(cfg.brokers...), kgo.ProducerLinger(0))
	if err != nil {
		return err
	}
	defer producer.Close()
	if err := bus.EnsureTopics(ctx, producer, 8, saga.InventoryCommands, saga.InventoryEvents); err != nil {
		return err
	}
	consumer, err := kgo.NewClient(append(bus.ConsumerOptions("orders", "orders-0", saga.InventoryEvents),
		kgo.SeedBrokers(cfg.brokers...))...)
	if err != nil {
		return err
	}
	defer consumer.Close()

	orders := saga.NewOrders(pool, &saga.Provider{URL: cfg.paymentURL, HTTP: &http.Client{Timeout: cfg.paymentTimeout}}, crash)
	relay := &outbox.Relay{Pool: pool, Client: producer, Source: "orders", Duplicate: cfg.duplicate, Crash: crash}

	mux := http.NewServeMux()
	mux.HandleFunc("POST /orders", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			SKU            string `json:"sku"`
			IdempotencyKey string `json:"idempotency_key"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.SKU == "" || req.IdempotencyKey == "" {
			http.Error(w, "sku and idempotency_key are required", http.StatusBadRequest)
			return
		}
		status, reason, err := orders.Create(r.Context(), req.IdempotencyKey, req.SKU)
		writeStatus(w, status, reason, err)
	})
	mux.HandleFunc("GET /orders/{key}", func(w http.ResponseWriter, r *http.Request) {
		wait, _ := time.ParseDuration(r.URL.Query().Get("wait"))
		if wait <= 0 {
			status, reason, err := orders.Status(r.Context(), r.PathValue("key"))
			writeStatus(w, status, reason, err)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), wait)
		defer cancel()
		status, reason, err := orders.Wait(ctx, r.PathValue("key"))
		writeStatus(w, status, reason, err)
	})
	mux.HandleFunc("GET /stats", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]int64{
			"duplicates_absorbed":  orders.Duplicates.Load(),
			"ambiguous_payments":   orders.Ambiguous.Load(),
			"published":            relay.Published.Load(),
			"published_duplicates": relay.Duplicated.Load(),
		})
	})
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		if err := pool.Ping(r.Context()); err != nil {
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
		}
	})
	srv := &http.Server{Addr: cfg.listenAddr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}

	errc := make(chan error, 4)
	go func() { errc <- fmt.Errorf("relay: %w", relay.Run(ctx)) }()
	go func() { errc <- fmt.Errorf("consumer: %w", bus.Consume(ctx, consumer, orders.Handle)) }()
	go func() { errc <- fmt.Errorf("payments: %w", orders.RunPayments(ctx, cfg.paymentWorkers)) }()
	go func() { errc <- srv.ListenAndServe() }()
	slog.Info("order listening", "addr", cfg.listenAddr, "duplicate_publish", cfg.duplicate, "crash", cfg.crash)
	select {
	case err := <-errc:
		return err
	case <-ctx.Done():
	}
	shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return srv.Shutdown(shutdown)
}

func writeStatus(w http.ResponseWriter, status saga.Status, reason string, err error) {
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		http.Error(w, "no such order", http.StatusNotFound)
		return
	case err != nil:
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]string{"status": string(status), "reason": reason})
}

func healthcheck() int {
	_, port, err := net.SplitHostPort(envOr("LISTEN_ADDR", ":8080"))
	if err != nil {
		return 1
	}
	resp, err := http.Get("http://127.0.0.1:" + port + "/healthz")
	if err != nil || resp.StatusCode != http.StatusOK {
		return 1
	}
	return 0
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
