// Command gateway is the buyer-facing endpoint. It starts the saga and holds
// the request until the purchase is decided, so the buyer's answer is the
// purchase's outcome, not merely its acceptance.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"syscall"
	"time"
)

type config struct {
	listenAddr string
	orderURL   string
	deadline   time.Duration
	// gateURL, when set, is the inventory service that answers whether a
	// purchase is worth starting.
	gateURL string
}

func main() {
	if len(os.Args) > 1 && os.Args[1] == "-healthcheck" {
		os.Exit(healthcheck())
	}
	if err := run(); err != nil {
		slog.Error("gateway exited", "err", err)
		os.Exit(1)
	}
}

func run() error {
	cfg := config{listenAddr: envOr("LISTEN_ADDR", ":8080"), orderURL: os.Getenv("ORDER_URL")}
	if cfg.orderURL == "" {
		return errors.New("ORDER_URL is required")
	}
	if os.Getenv("SOLD_OUT_GATE") == "1" {
		if cfg.gateURL = os.Getenv("INVENTORY_URL"); cfg.gateURL == "" {
			return errors.New("SOLD_OUT_GATE needs INVENTORY_URL")
		}
	}
	var err error
	if cfg.deadline, err = time.ParseDuration(envOr("DEADLINE", "8s")); err != nil {
		return fmt.Errorf("DEADLINE: %w", err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	g := &gateway{cfg: cfg, client: &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: 512}}}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /buy", g.buy)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {})
	srv := &http.Server{Addr: cfg.listenAddr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	errc := make(chan error, 1)
	go func() { errc <- srv.ListenAndServe() }()
	slog.Info("gateway listening", "addr", cfg.listenAddr, "deadline", cfg.deadline, "sold_out_gate", cfg.gateURL != "")
	select {
	case err := <-errc:
		return err
	case <-ctx.Done():
	}
	shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return srv.Shutdown(shutdown)
}

type gateway struct {
	cfg    config
	client *http.Client
}

type buyRequest struct {
	SKU            string `json:"sku"`
	IdempotencyKey string `json:"idempotency_key"`
}

type orderStatus struct {
	Status string `json:"status"`
	Reason string `json:"reason"`
}

// buy answers only with what the order service has committed. Until the
// order is terminal, and whenever the order service cannot be reached, the
// answer is 504: the purchase may still complete, and the buyer must not be
// told it failed.
func (g *gateway) buy(w http.ResponseWriter, r *http.Request) {
	var req buyRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.SKU == "" || req.IdempotencyKey == "" {
		reply(w, http.StatusBadRequest, orderStatus{Status: "rejected", Reason: "sku and idempotency_key are required"})
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), g.cfg.deadline)
	defer cancel()

	if g.soldOut(ctx, req) {
		reply(w, http.StatusConflict, orderStatus{Status: "rejected", Reason: "sold out"})
		return
	}

	var s orderStatus
	var err error
	// Creating is idempotent per key, so it is retried through an order
	// service restart.
	for {
		s, err = g.create(ctx, req)
		if err == nil || ctx.Err() != nil {
			break
		}
		pause(ctx, 50*time.Millisecond)
	}
	for err == nil && !terminal(s.Status) && ctx.Err() == nil {
		var next orderStatus
		if next, err = g.wait(ctx, req.IdempotencyKey); err == nil {
			s = next
		} else if ctx.Err() == nil {
			err = nil
			pause(ctx, 50*time.Millisecond)
		}
	}
	switch {
	case err == nil && s.Status == "confirmed":
		reply(w, http.StatusOK, s)
	case err == nil && s.Status == "rejected":
		reply(w, http.StatusConflict, s)
	case err == nil && s.Status == "compensated":
		reply(w, http.StatusPaymentRequired, s)
	default:
		reply(w, http.StatusGatewayTimeout, orderStatus{Status: "unknown", Reason: s.Status})
	}
}

// soldOut reports whether the buyer can be told "sold out" without starting a
// saga: the shelf reads empty and this key has no order. The second part keeps
// a retry honest. A buyer who already holds a unit, and retries because the
// answer was lost, must hear about that purchase, not about an empty shelf.
// Anything short of both definite answers is false: the saga then decides.
func (g *gateway) soldOut(ctx context.Context, req buyRequest) bool {
	if g.cfg.gateURL == "" {
		return false
	}
	body, err := json.Marshal(req)
	if err != nil {
		return false
	}
	gate, err := http.NewRequestWithContext(ctx, http.MethodPost, g.cfg.gateURL+"/gate", bytes.NewReader(body))
	if err != nil {
		return false
	}
	gate.Header.Set("Content-Type", "application/json")
	if g.status(gate) != http.StatusConflict {
		return false
	}
	order, err := http.NewRequestWithContext(ctx, http.MethodGet, g.cfg.orderURL+"/orders/"+url.PathEscape(req.IdempotencyKey), nil)
	if err != nil {
		return false
	}
	return g.status(order) == http.StatusNotFound
}

// status is the HTTP status of req, or zero when there was no reply.
func (g *gateway) status(req *http.Request) int {
	resp, err := g.client.Do(req)
	if err != nil {
		return 0
	}
	defer resp.Body.Close()
	io.Copy(io.Discard, resp.Body)
	return resp.StatusCode
}

func terminal(status string) bool {
	return status == "confirmed" || status == "rejected" || status == "compensated"
}

func (g *gateway) create(ctx context.Context, req buyRequest) (orderStatus, error) {
	body, err := json.Marshal(req)
	if err != nil {
		return orderStatus{}, err
	}
	hreq, err := http.NewRequestWithContext(ctx, http.MethodPost, g.cfg.orderURL+"/orders", bytes.NewReader(body))
	if err != nil {
		return orderStatus{}, err
	}
	hreq.Header.Set("Content-Type", "application/json")
	return g.do(hreq)
}

func (g *gateway) wait(ctx context.Context, key string) (orderStatus, error) {
	// The key is the client's: escaped, a "/", "?" or "#" in it stays part
	// of the key instead of ending the path segment.
	hreq, err := http.NewRequestWithContext(ctx, http.MethodGet, g.cfg.orderURL+"/orders/"+url.PathEscape(key)+"?wait=2s", nil)
	if err != nil {
		return orderStatus{}, err
	}
	return g.do(hreq)
}

func (g *gateway) do(req *http.Request) (orderStatus, error) {
	resp, err := g.client.Do(req)
	if err != nil {
		return orderStatus{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return orderStatus{}, fmt.Errorf("order service: status %d", resp.StatusCode)
	}
	var s orderStatus
	return s, json.NewDecoder(resp.Body).Decode(&s)
}

func pause(ctx context.Context, d time.Duration) {
	select {
	case <-time.After(d):
	case <-ctx.Done():
	}
}

func reply(w http.ResponseWriter, code int, body orderStatus) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(body)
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
