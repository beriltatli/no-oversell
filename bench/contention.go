package bench

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
)

// Contention is what Postgres saw while a run's load arrived: how many
// client transactions were open at once, and how many of those were blocked
// on a lock, sampled from pg_stat_activity.
type Contention struct {
	Samples         int     `json:"samples"`
	MeanOpen        float64 `json:"mean_open_transactions"`
	MaxOpen         int     `json:"max_open_transactions"`
	MeanLockWaiters float64 `json:"mean_lock_waiters"`
	// Sessions is the mean number of sessions per sample in each state, as
	// "state/wait": "active/Lock:transactionid" waits for a row lock,
	// "active/-" is running, "idle in transaction/Client:ClientRead" waits
	// for the service to send its next statement, and "idle/..." is a free
	// pooled connection.
	Sessions map[string]float64 `json:"mean_sessions"`
}

// SampleContention returns a function for Execute's during argument. It
// samples every interval between from and to after it starts, on its own
// connection, which it leaves out of the count.
func (h *Harness) SampleContention(from, to, every time.Duration, out *Contention) func(context.Context) error {
	return func(ctx context.Context) error {
		conn, err := pgx.Connect(ctx, h.PGURL)
		if err != nil {
			return err
		}
		defer conn.Close(context.Background())
		start := time.Now()
		select {
		case <-time.After(from):
		case <-ctx.Done():
			return ctx.Err()
		}
		tick := time.NewTicker(every)
		defer tick.Stop()
		var open, waiters int
		sessions := map[string]int{}
		for time.Since(start) < to {
			rows, err := conn.Query(ctx, `
				SELECT coalesce(state, '-'), coalesce(wait_event_type, '-'), coalesce(wait_event, '-')
				FROM pg_stat_activity
				WHERE backend_type = 'client backend' AND datname = current_database()
				  AND pid <> pg_backend_pid()`)
			if err != nil {
				return err
			}
			o := 0
			for rows.Next() {
				var state, kind, event string
				if err := rows.Scan(&state, &kind, &event); err != nil {
					rows.Close()
					return err
				}
				if state != "idle" {
					o++
				}
				if kind == "Lock" {
					waiters++
				}
				if kind == "-" {
					sessions[state+"/-"]++
				} else {
					sessions[state+"/"+kind+":"+event]++
				}
			}
			if err := rows.Err(); err != nil {
				return err
			}
			out.Samples++
			open += o
			out.MaxOpen = max(out.MaxOpen, o)
			select {
			case <-tick.C:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		if out.Samples > 0 {
			out.MeanOpen = float64(open) / float64(out.Samples)
			out.MeanLockWaiters = float64(waiters) / float64(out.Samples)
			out.Sessions = make(map[string]float64, len(sessions))
			for k, n := range sessions {
				out.Sessions[k] = float64(n) / float64(out.Samples)
			}
		}
		return nil
	}
}
