package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// TestSoldOutGate drives buy against a fake inventory and order service. The
// gate may answer "sold out" only on an empty shelf and a key with no order;
// in every other case the saga decides, and the buyer hears its outcome.
func TestSoldOutGate(t *testing.T) {
	const down = -1
	for _, tc := range []struct {
		name         string
		gate         int
		hasOrder     bool
		wantCode     int
		wantCreation bool
	}{
		{name: "empty shelf, no order", gate: http.StatusConflict, wantCode: http.StatusConflict},
		{name: "empty shelf, retry of a confirmed purchase", gate: http.StatusConflict, hasOrder: true, wantCode: http.StatusOK, wantCreation: true},
		{name: "units on the shelf", gate: http.StatusOK, wantCode: http.StatusOK, wantCreation: true},
		{name: "gate answers an error", gate: http.StatusInternalServerError, wantCode: http.StatusOK, wantCreation: true},
		{name: "gate unreachable", gate: down, wantCode: http.StatusOK, wantCreation: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			created := false
			mux := http.NewServeMux()
			mux.HandleFunc("POST /orders", func(w http.ResponseWriter, r *http.Request) {
				created = true
				json.NewEncoder(w).Encode(orderStatus{Status: "confirmed"})
			})
			mux.HandleFunc("GET /orders/{key}", func(w http.ResponseWriter, r *http.Request) {
				if !tc.hasOrder {
					http.Error(w, "no such order", http.StatusNotFound)
					return
				}
				json.NewEncoder(w).Encode(orderStatus{Status: "confirmed"})
			})
			orders := httptest.NewServer(mux)
			defer orders.Close()
			inventory := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(tc.gate)
			}))
			defer inventory.Close()
			if tc.gate == down {
				inventory.Close()
			}

			g := &gateway{cfg: config{orderURL: orders.URL, gateURL: inventory.URL, deadline: 500 * time.Millisecond}, client: orders.Client()}
			body, _ := json.Marshal(buyRequest{SKU: "flash-1", IdempotencyKey: "k"})
			rec := httptest.NewRecorder()
			g.buy(rec, httptest.NewRequest(http.MethodPost, "/buy", strings.NewReader(string(body))))
			if rec.Code != tc.wantCode {
				t.Errorf("status %d, body %s; want %d", rec.Code, rec.Body, tc.wantCode)
			}
			if created != tc.wantCreation {
				t.Errorf("order created = %v, want %v", created, tc.wantCreation)
			}
		})
	}
}

// TestBuyAnswersForKeysThatNeedEscaping drives buy against a fake order
// service that confirms an order only when asked for it under its own key.
// A key spliced into the path unescaped is asked for under another key, or
// not routed at all, and the buyer waits out the deadline for a 504.
func TestBuyAnswersForKeysThatNeedEscaping(t *testing.T) {
	for _, key := range []string{"plain-0001", "a/b", "a?b", "a#b", "a b", "a%2Fb", "ü"} {
		t.Run(key, func(t *testing.T) {
			mux := http.NewServeMux()
			mux.HandleFunc("POST /orders", func(w http.ResponseWriter, r *http.Request) {
				json.NewEncoder(w).Encode(orderStatus{Status: "reserving"})
			})
			mux.HandleFunc("GET /orders/{key}", func(w http.ResponseWriter, r *http.Request) {
				if got := r.PathValue("key"); got != key {
					http.Error(w, "no order "+got, http.StatusNotFound)
					return
				}
				json.NewEncoder(w).Encode(orderStatus{Status: "confirmed"})
			})
			orders := httptest.NewServer(mux)
			defer orders.Close()

			g := &gateway{cfg: config{orderURL: orders.URL, deadline: 500 * time.Millisecond}, client: orders.Client()}
			body, _ := json.Marshal(buyRequest{SKU: "flash-1", IdempotencyKey: key})
			rec := httptest.NewRecorder()
			g.buy(rec, httptest.NewRequest(http.MethodPost, "/buy", strings.NewReader(string(body))))
			if rec.Code != http.StatusOK {
				t.Fatalf("key %q: status %d, body %s; want 200 confirmed", key, rec.Code, rec.Body)
			}
		})
	}
}
