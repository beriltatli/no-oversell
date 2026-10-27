package bench

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os/exec"
	"time"
)

// Scenario is one column of the chaos matrix: the faults the services start
// with, and an action that runs beside the load.
type Scenario struct {
	Name        string `json:"name"`
	Description string `json:"description"`
	Faults      Faults `json:"faults"`
	// During gets the length of the load; nil means nothing runs beside it.
	During func(ctx context.Context, load time.Duration) error `json:"-"`
}

// Scenarios are the brief's fault list, each on top of baseline, which
// keeps the saga's own failure paths (declines, ambiguous charges, expiry)
// running in every cell.
func Scenarios(baseline Faults) []Scenario {
	with := func(change func(*Faults)) Faults {
		f := baseline
		change(&f)
		return f
	}
	return []Scenario{
		{Name: "none", Description: "baseline only: the control column", Faults: baseline},
		{
			Name:        "kill",
			Description: "docker kill of inventory, order, payment and gateway in turn, each started again 1 s later",
			Faults:      baseline,
			During:      killInTurn("inventory", "order", "payment", "gateway"),
		},
		{
			Name:        "crash-after-commit",
			Description: "every commit point, and the relay between publishing and marking, crashes its process with probability 0.001",
			// About five crashes per service per run. At 0.003 the order
			// service crashed about once a second, and Docker's restart
			// backoff, which doubles the delay for a container that lived
			// under ten seconds, kept it down for minutes: the cell measured
			// the backoff, not the recovery.
			Faults: with(func(f *Faults) {
				f.InventoryCrash = "inventory.reserve=0.001,inventory.confirm=0.001,relay.published=0.001"
				f.OrderCrash = "order.create=0.001,order.event=0.001,order.paid=0.001,relay.published=0.001"
			}),
		},
		{
			Name:        "broker-restart",
			Description: "Redpanda killed and restarted twice while messages are in flight",
			Faults:      baseline,
			During:      restartBroker(2),
		},
		{
			Name:        "duplicates",
			Description: "both relays publish every message twice",
			Faults:      with(func(f *Faults) { f.DuplicatePublish = true }),
		},
		{
			Name: "network",
			Description: "every link to Postgres, Redis, the payment provider and the order service through toxiproxy: " +
				"20±20 ms latency between services, 2±2 ms to the stores, and connections cut after a fixed number of bytes",
			Faults: with(func(f *Faults) { f.Network = true }),
			During: degradeNetwork,
		},
		{
			Name:        "ambiguous-payment",
			Description: "30% of payment calls answer after the caller's timeout, half of them having charged",
			Faults:      with(func(f *Faults) { f.PaymentAmbiguousRate = 0.3 }),
		},
		{
			Name:        "ttl-race",
			Description: "reservation TTL 300 ms against payment latency 250 ms: confirmations race expiry",
			Faults: with(func(f *Faults) {
				f.ReservationTTL = 300 * time.Millisecond
				f.PaymentLatency = 250 * time.Millisecond
			}),
		},
	}
}

func docker(ctx context.Context, args ...string) error {
	if out, err := exec.CommandContext(ctx, "docker", args...).CombinedOutput(); err != nil {
		return fmt.Errorf("docker %v: %v: %s", args, err, out)
	}
	return nil
}

// killInTurn kills each service with SIGKILL at evenly spaced points of the
// load, measured from its start, and starts it again a second later: no
// shutdown hook runs, in-flight requests and transactions are cut wherever
// they are.
func killInTurn(services ...string) func(context.Context, time.Duration) error {
	return func(ctx context.Context, load time.Duration) error {
		start := time.Now()
		gap := load / time.Duration(len(services)+1)
		for i, svc := range services {
			if err := sleep(ctx, time.Until(start.Add(time.Duration(i+1)*gap))); err != nil {
				return err
			}
			name := "no-oversell-" + svc + "-1"
			if err := docker(ctx, "kill", name); err != nil {
				return err
			}
			if err := sleep(ctx, time.Second); err != nil {
				return err
			}
			if err := docker(ctx, "start", name); err != nil {
				return err
			}
		}
		return nil
	}
}

func restartBroker(times int) func(context.Context, time.Duration) error {
	return func(ctx context.Context, load time.Duration) error {
		start := time.Now()
		gap := load / time.Duration(times+1)
		for i := range times {
			if err := sleep(ctx, time.Until(start.Add(time.Duration(i+1)*gap))); err != nil {
				return err
			}
			if err := docker(ctx, "restart", "-t", "0", "no-oversell-redpanda-1"); err != nil {
				return err
			}
		}
		return nil
	}
}

// degradeNetwork adds toxics to every proxy for the length of the load and
// removes them afterwards, so the system recovers on a clean network before
// it is checked.
//
// Toxiproxy works on TCP streams, so it cannot drop packets; TCP would
// retransmit them and turn the loss into latency anyway. What packet loss
// does to an application is approximated by its visible effects: latency
// with jitter, and connections that die mid-stream. limit_data closes a
// connection after a number of bytes, so pooled connections die regularly,
// in the middle of a transaction or a request.
//
// The stores get far less latency than the links between services. With
// 20±20 ms on the Postgres link, pessimistic delivered nothing at 100/s: it
// holds the stock row's lock across about eight round trips, so each one's
// latency is paid while every other claim waits (sessions sampled holding
// the lock "idle in transaction", waiting on the client). That is a capacity
// limit, measured in Phase 5, not a fault this matrix is about.
func degradeNetwork(ctx context.Context, load time.Duration) error {
	tp := toxiproxy{url: envOr("NO_OVERSELL_TOXIPROXY", "http://127.0.0.1:58474")}
	if err := tp.reset(ctx); err != nil {
		return err
	}
	links := map[string]struct{ latency, jitter, cut int }{
		"inventory_pg":    {2, 2, 200_000},
		"order_pg":        {2, 2, 200_000},
		"inventory_redis": {2, 2, 100_000},
		"payment":         {20, 20, 20_000},
		"order":           {20, 20, 20_000},
	}
	for proxy, l := range links {
		for _, t := range []toxic{
			{Name: "latency", Type: "latency", Stream: "downstream", Toxicity: 1,
				Attributes: map[string]int{"latency": l.latency, "jitter": l.jitter}},
			{Name: "cut", Type: "limit_data", Stream: "downstream", Toxicity: 1,
				Attributes: map[string]int{"bytes": l.cut}},
		} {
			if err := tp.add(ctx, proxy, t); err != nil {
				return err
			}
		}
	}
	if err := sleep(ctx, load); err != nil {
		return err
	}
	return tp.reset(ctx)
}

type toxic struct {
	Name       string         `json:"name"`
	Type       string         `json:"type"`
	Stream     string         `json:"stream"`
	Toxicity   float64        `json:"toxicity"`
	Attributes map[string]int `json:"attributes"`
}

type toxiproxy struct{ url string }

func (t toxiproxy) add(ctx context.Context, proxy string, x toxic) error {
	body, err := json.Marshal(x)
	if err != nil {
		return err
	}
	return t.post(ctx, "/proxies/"+proxy+"/toxics", body)
}

// reset removes every toxic and re-enables every proxy.
func (t toxiproxy) reset(ctx context.Context) error {
	return t.post(ctx, "/reset", nil)
}

func (t toxiproxy) post(ctx context.Context, path string, body []byte) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, t.url+path, bytes.NewReader(body))
	if err != nil {
		return err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return fmt.Errorf("toxiproxy %s: %w", path, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		return fmt.Errorf("toxiproxy %s: status %d", path, resp.StatusCode)
	}
	return nil
}

func sleep(ctx context.Context, d time.Duration) error {
	select {
	case <-time.After(d):
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
