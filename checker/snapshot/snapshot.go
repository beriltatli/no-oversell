// Package snapshot reads the final state out of the stores for the checker.
// It shares no code with the services: it knows the schemas and key layouts,
// not the logic that writes them.
package snapshot

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	"github.com/jackc/pgx/v5"
	"github.com/redis/go-redis/v9"

	"github.com/beriltatli/no-oversell/checker"
)

// StockSource names where the authoritative available count lives. It is
// stated by the caller, never inferred: a reader that guessed could read a
// stale copy and report a broken system as healthy.
type StockSource string

const (
	StockInPostgres StockSource = "postgres"
	StockInBuckets  StockSource = "buckets"
	StockInRedis    StockSource = "redis"
)

type Options struct {
	PaymentLedger bool
	TTLElapsed    bool
	StockIn       StockSource
}

func Read(ctx context.Context, conn *pgx.Conn, rdb *redis.Client, opts Options) (checker.State, error) {
	s := checker.State{PaymentLedger: opts.PaymentLedger, TTLElapsed: opts.TTLElapsed}
	// One REPEATABLE READ transaction, so stock and orders come from the
	// same snapshot even if something is still writing.
	tx, err := conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return s, err
	}
	defer tx.Rollback(ctx)

	// initial and price always come from the stock table: they are
	// configuration, written once before the run.
	rows, err := tx.Query(ctx, `SELECT sku, initial, available, reserved, price_cents FROM stock ORDER BY sku`)
	if err != nil {
		return s, err
	}
	s.SKUs, err = pgx.CollectRows(rows, func(r pgx.CollectableRow) (checker.SKU, error) {
		var k checker.SKU
		return k, r.Scan(&k.SKU, &k.Initial, &k.Available, &k.Reserved, &k.PriceCents)
	})
	if err != nil {
		return s, err
	}

	for i := range s.SKUs {
		switch opts.StockIn {
		case StockInPostgres:
		case StockInBuckets:
			err = tx.QueryRow(ctx,
				`SELECT coalesce(sum(available), 0), count(*) FROM stock_bucket WHERE sku = $1`,
				s.SKUs[i].SKU).Scan(&s.SKUs[i].Available, new(int))
		case StockInRedis:
			s.SKUs[i].Available, err = redisAvailable(ctx, rdb, s.SKUs[i].SKU)
		default:
			err = fmt.Errorf("unknown stock source %q", opts.StockIn)
		}
		if err != nil {
			return s, err
		}
	}

	rows, err = tx.Query(ctx, `
		SELECT idempotency_key, sku, status, bucket, stock_version,
		       (extract(epoch FROM created_at) * 1e9)::bigint
		FROM orders ORDER BY created_at`)
	if err != nil {
		return s, err
	}
	s.Orders, err = pgx.CollectRows(rows, func(r pgx.CollectableRow) (checker.Order, error) {
		var o checker.Order
		return o, r.Scan(&o.Key, &o.SKU, &o.Status, &o.Bucket, &o.StockVersion, &o.CreatedAt)
	})
	return s, err
}

// redisAvailable reads the hash the Redis strategy decrements. The key
// layout is duplicated here on purpose rather than imported.
func redisAvailable(ctx context.Context, rdb *redis.Client, sku string) (int, error) {
	if rdb == nil {
		return 0, errors.New("stock is in redis but no redis client was given")
	}
	v, err := rdb.HGet(ctx, "stock:"+sku, "available").Result()
	if err != nil {
		return 0, fmt.Errorf("redis stock:%s: %w", sku, err)
	}
	return strconv.Atoi(v)
}
