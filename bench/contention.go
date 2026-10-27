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
		for time.Since(start) < to {
			var o, w int
			if err := conn.QueryRow(ctx, `
				SELECT count(*) FILTER (WHERE state <> 'idle'),
				       count(*) FILTER (WHERE wait_event_type = 'Lock')
				FROM pg_stat_activity
				WHERE backend_type = 'client backend' AND datname = current_database()
				  AND pid <> pg_backend_pid()`).Scan(&o, &w); err != nil {
				return err
			}
			out.Samples++
			open += o
			waiters += w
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
		}
		return nil
	}
}
