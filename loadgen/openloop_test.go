package loadgen

import (
	"bytes"
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/beriltatli/no-oversell/checker/history"
)

func TestArrivalsDoNotWaitForReplies(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(50 * time.Millisecond)
	}))
	defer srv.Close()

	var buf bytes.Buffer
	rec := history.NewRecorder(&buf, time.Now())
	sum, err := Run(context.Background(), Config{
		URL: srv.URL, SKU: "A", Rate: 200, Count: 100,
		Timeout: time.Second, MaxConns: 200, KeyPrefix: "t-",
	}, rec)
	if err != nil {
		t.Fatal(err)
	}
	// Closed-loop with one client would take 100 x 50ms = 5s.
	if sum.Wall > 1500*time.Millisecond {
		t.Fatalf("100 arrivals at 200/s took %v; the generator waited for replies", sum.Wall)
	}
	if sum.OK != 100 {
		t.Fatalf("ok = %d, want 100", sum.OK)
	}
	events, _ := history.Read(&buf)
	ops, err := history.Pair(events)
	if err != nil {
		t.Fatal(err)
	}
	for _, op := range ops {
		if latency := time.Duration(op.Done - op.Invoke); latency < 50*time.Millisecond {
			t.Fatalf("%s latency %v is below the server's service time", op.Key, latency)
		}
	}
}

func TestClassify(t *testing.T) {
	dialErr := &net.OpError{Op: "dial", Err: errors.New("connection refused")}
	readErr := &net.OpError{Op: "read", Err: errors.New("connection reset by peer")}
	cases := []struct {
		name string
		code int
		err  error
		want history.Type
	}{
		{"confirmed", 200, nil, history.OK},
		{"sold out", 409, nil, history.Fail},
		{"unknown sku", 404, nil, history.Fail},
		{"bad request", 400, nil, history.Fail},
		{"retries exhausted", 429, nil, history.Fail},
		{"saga compensated", 402, nil, history.Fail},
		{"saga undecided at the deadline", 504, nil, history.Unknown},
		{"server could not vouch for outcome", 503, nil, history.Unknown},
		{"server error", 500, nil, history.Unknown},
		{"never connected", 0, dialErr, history.Fail},
		{"reset after sending", 0, readErr, history.Unknown},
		{"timeout", 0, context.DeadlineExceeded, history.Unknown},
	}
	for _, tc := range cases {
		var resp *http.Response
		if tc.err == nil {
			resp = &http.Response{StatusCode: tc.code, Status: http.StatusText(tc.code)}
		}
		if got, _ := classify(resp, tc.err); got != tc.want {
			t.Errorf("%s: got %s, want %s", tc.name, got, tc.want)
		}
	}
}
