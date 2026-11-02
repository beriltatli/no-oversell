package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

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
