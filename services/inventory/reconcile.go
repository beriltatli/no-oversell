package main

import (
	"context"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/beriltatli/no-oversell/inventory"
)

// reconcile closes the Redis strategy's dual write by rolling it forward.
// Redis is the record of which units were sold; an order that never reached
// Postgres is written from the claim, every interval. Rolling back instead,
// returning the unit to Redis, would race a request whose insert is still
// in flight: if that insert then committed, the unit would be sold twice.
// Rolling forward has no such race: the late insert hits the primary key,
// and the request answers with the order the reconciler wrote. The buyer
// whose request timed out was told "unknown", and a purchase that
// happened is one of the two answers "unknown" allows.
func reconcile(ctx context.Context, pool *pgxpool.Pool, store *inventory.RedisLua, interval time.Duration) error {
	for {
		select {
		case <-time.After(interval):
		case <-ctx.Done():
			return ctx.Err()
		}
		n, err := reconcileOnce(ctx, pool, store)
		if err != nil && ctx.Err() == nil {
			slog.Warn("reconcile failed", "err", err)
		}
		if n > 0 {
			slog.Info("reconciled orders from redis claims", "orders", n)
		}
	}
}

func reconcileOnce(ctx context.Context, pool *pgxpool.Pool, store *inventory.RedisLua) (int, error) {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(ctx)
	// Claims read before a reset that empties both stores must not be
	// written after it: a pass runs whole on one side of the reset, and
	// across replicas only one pass runs at a time.
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, inventory.ReconcileLock); err != nil {
		return 0, err
	}
	rows, err := tx.Query(ctx, `SELECT sku FROM stock`)
	if err != nil {
		return 0, err
	}
	skus, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return 0, err
	}
	var written int
	for _, sku := range skus {
		claims, err := store.Claims(ctx, sku)
		if err != nil {
			return written, err
		}
		keys := make([]string, 0, len(claims))
		versions := make([]int64, 0, len(claims))
		for key, version := range claims {
			keys = append(keys, key)
			versions = append(versions, version)
		}
		tag, err := tx.Exec(ctx, `
			INSERT INTO orders (idempotency_key, sku, status, bucket, stock_version)
			SELECT c.key, $1, 'confirmed', 0, c.version
			FROM unnest($2::text[], $3::bigint[]) AS c(key, version)
			WHERE NOT EXISTS (SELECT 1 FROM orders o WHERE o.idempotency_key = c.key)
			ON CONFLICT (idempotency_key) DO NOTHING`, sku, keys, versions)
		if err != nil {
			return written, err
		}
		written += int(tag.RowsAffected())
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, err
	}
	return written, nil
}
