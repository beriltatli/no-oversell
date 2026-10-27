package outbox

import (
	"context"
	"fmt"
	"log/slog"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/beriltatli/no-oversell/bus"
	"github.com/beriltatli/no-oversell/crashpoint"
)

// Relay publishes committed outbox rows in id order and marks them
// published. It publishes before it marks, so a crash in between publishes
// the rows again: duplicates are the price of never losing one, and the
// consumers' FirstDelivery absorbs them.
type Relay struct {
	Pool   *pgxpool.Pool
	Client *kgo.Client
	// Source prefixes message IDs and must be unique per database, so IDs
	// from two services' outboxes never collide.
	Source string
	// Duplicate publishes every message twice: injected redelivery.
	Duplicate bool
	Crash     *crashpoint.Points

	Published  atomic.Int64
	Duplicated atomic.Int64
}

const relayBatch = 256

// Run publishes until ctx is done. It waits on the outbox trigger's
// notification rather than polling, with a slow poll as a backstop for a
// notification missed while the listening connection was being replaced.
func (r *Relay) Run(ctx context.Context) error {
	for {
		err := r.listen(ctx)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		slog.Warn("relay listener lost, reconnecting", "err", err)
		time.Sleep(100 * time.Millisecond)
	}
}

func (r *Relay) listen(ctx context.Context) error {
	conn, err := r.Pool.Acquire(ctx)
	if err != nil {
		return err
	}
	defer conn.Release()
	if _, err := conn.Exec(ctx, "LISTEN outbox"); err != nil {
		return err
	}
	for {
		n, err := r.publishBatch(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			slog.Warn("relay batch failed", "err", err)
			time.Sleep(100 * time.Millisecond)
			continue
		}
		if n == relayBatch {
			continue
		}
		wait, cancel := context.WithTimeout(ctx, time.Second)
		_, err = conn.Conn().WaitForNotification(wait)
		timedOut := wait.Err() != nil
		cancel()
		if err != nil && !timedOut {
			return fmt.Errorf("outbox listen: %w", err)
		}
		if conn.Conn().IsClosed() {
			return fmt.Errorf("outbox listen: connection closed")
		}
	}
}

func (r *Relay) publishBatch(ctx context.Context) (int, error) {
	tx, err := r.Pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(ctx)
	// SKIP LOCKED lets a second relay run beside this one without
	// publishing the same rows at the same time; it is not needed for
	// correctness, only to keep duplicates to the crash case.
	rows, err := tx.Query(ctx, `
		SELECT id, topic, key, payload FROM outbox
		WHERE published_at IS NULL ORDER BY id LIMIT $1 FOR UPDATE SKIP LOCKED`, relayBatch)
	if err != nil {
		return 0, err
	}
	var ids []int64
	var records []*kgo.Record
	for rows.Next() {
		var id int64
		var m bus.Message
		if err := rows.Scan(&id, &m.Topic, &m.Key, &m.Value); err != nil {
			return 0, err
		}
		m.ID = r.Source + ":" + strconv.FormatInt(id, 10)
		ids = append(ids, id)
		records = append(records, bus.Record(m))
		if r.Duplicate {
			records = append(records, bus.Record(m))
		}
	}
	if err := rows.Err(); err != nil {
		return 0, err
	}
	if len(ids) == 0 {
		return 0, nil
	}
	if err := r.Client.ProduceSync(ctx, records...).FirstErr(); err != nil {
		return 0, fmt.Errorf("publish: %w", err)
	}
	r.Crash.Hit("relay.published")
	if _, err := tx.Exec(ctx, `UPDATE outbox SET published_at = clock_timestamp() WHERE id = ANY($1)`, ids); err != nil {
		return 0, err
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, err
	}
	r.Published.Add(int64(len(ids)))
	if r.Duplicate {
		r.Duplicated.Add(int64(len(ids)))
	}
	return len(ids), nil
}
