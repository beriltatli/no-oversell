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
	"github.com/jackc/pgx/v5/pgconn"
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
	// Saga, when set, takes orders from the order service's database,
	// reserved stock and the units' versions from inventory's reservations,
	// and the ledger from the payment provider's database.
	Saga *SagaStores
}

// SagaStores are the other two services' databases. Each is read in its own
// transaction: there is no snapshot that spans databases, which is why the
// checker runs only once the system is quiet.
type SagaStores struct {
	Orders   *pgx.Conn
	Payments *pgx.Conn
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

	if opts.Saga != nil {
		return readSaga(ctx, tx, opts.Saga, s)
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

// sagaStatus maps the order service's statuses onto the checker's three.
// Every terminal status that is not a sale is a purchase that did not
// happen; every other status is a purchase still in flight.
func sagaStatus(status string) checker.OrderStatus {
	switch status {
	case "confirmed":
		return checker.Confirmed
	case "rejected", "compensated":
		return checker.Compensated
	}
	return checker.Pending
}

func readSaga(ctx context.Context, inventoryTx pgx.Tx, stores *SagaStores, s checker.State) (checker.State, error) {
	s.PaymentLedger = true
	reserved := map[string]int{}
	type unit struct {
		bucket  int
		version int64
	}
	units := map[string]unit{}
	rows, err := inventoryTx.Query(ctx, `SELECT idempotency_key, sku, status, bucket, stock_version FROM reservations`)
	if err != nil {
		return s, err
	}
	for rows.Next() {
		var key, sku, status string
		var u unit
		if err := rows.Scan(&key, &sku, &status, &u.bucket, &u.version); err != nil {
			return s, err
		}
		if status == "reserved" {
			reserved[sku]++
		}
		units[key] = u
	}
	if err := rows.Err(); err != nil {
		return s, err
	}
	for i := range s.SKUs {
		s.SKUs[i].Reserved = reserved[s.SKUs[i].SKU]
	}

	err = readOnly(ctx, stores.Orders, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `
			SELECT idempotency_key, sku, status, (extract(epoch FROM created_at) * 1e9)::bigint
			FROM orders ORDER BY created_at`)
		if err != nil {
			return err
		}
		s.Orders, err = pgx.CollectRows(rows, func(r pgx.CollectableRow) (checker.Order, error) {
			var o checker.Order
			var status string
			if err := r.Scan(&o.Key, &o.SKU, &status, &o.CreatedAt); err != nil {
				return o, err
			}
			o.Status = sagaStatus(status)
			u := units[o.Key]
			o.Bucket, o.StockVersion = u.bucket, u.version
			return o, nil
		})
		return err
	})
	if err != nil {
		return s, fmt.Errorf("orders: %w", err)
	}

	err = readOnly(ctx, stores.Payments, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `SELECT id::text, idempotency_key, amount_cents FROM charges ORDER BY id`)
		if err != nil {
			return err
		}
		if s.Charges, err = pgx.CollectRows(rows, pgx.RowToStructByPos[checker.Charge]); err != nil {
			return err
		}
		rows, err = tx.Query(ctx, `SELECT id::text, idempotency_key, amount_cents FROM refunds ORDER BY id`)
		if err != nil {
			return err
		}
		s.Refunds, err = pgx.CollectRows(rows, pgx.RowToStructByPos[checker.Refund])
		return err
	})
	if err != nil {
		return s, fmt.Errorf("payments: %w", err)
	}
	err = readOnly(ctx, stores.Payments, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `SELECT DISTINCT idempotency_key FROM ambiguous_answers WHERE operation = 'charge' ORDER BY 1`)
		if err != nil {
			return err
		}
		s.AmbiguousKeys, err = pgx.CollectRows(rows, pgx.RowTo[string])
		return err
	})
	// A database created before the provider recorded its ambiguous
	// answers has no such table: latency is then reported undivided.
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "42P01" {
		err = nil
	}
	if err != nil {
		return s, fmt.Errorf("payments, ambiguous answers: %w", err)
	}
	return s, nil
}

func readOnly(ctx context.Context, conn *pgx.Conn, read func(pgx.Tx) error) error {
	tx, err := conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	return read(tx)
}
