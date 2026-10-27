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

// Run publishes until ctx is done. It polls, backing off while the outbox
// is empty. It does not use LISTEN/NOTIFY: NOTIFY takes a database-wide lock
// at commit, and with a trigger on every outbox insert the saga's commits
// queued on it (wait event Lock:object in half the active samples of a
// 300/s run).
func (r *Relay) Run(ctx context.Context) error {
	const maxIdle = 50 * time.Millisecond
	idle := time.Millisecond
	for {
		n, err := r.publishBatch(ctx)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err != nil {
			slog.Warn("relay batch failed", "err", err)
			idle = maxIdle
		}
		if n > 0 {
			idle = time.Millisecond
			continue
		}
		select {
		case <-time.After(idle):
		case <-ctx.Done():
			return ctx.Err()
		}
		idle = min(2*idle, maxIdle)
	}
}

func (r *Relay) publishBatch(ctx context.Context) (int, error) {
	var pending bool
	if err := r.Pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM outbox WHERE published_at IS NULL)`).Scan(&pending); err != nil || !pending {
		return 0, err
	}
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
