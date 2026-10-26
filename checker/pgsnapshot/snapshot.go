// Package pgsnapshot reads the final state out of Postgres for the checker.
// It shares no code with the services: it knows the schema, not the logic
// that writes it.
package pgsnapshot

import (
	"context"

	"github.com/jackc/pgx/v5"

	"github.com/beriltatli/no-oversell/checker"
)

type Options struct {
	PaymentLedger bool
	TTLElapsed    bool
}

func Read(ctx context.Context, conn *pgx.Conn, opts Options) (checker.State, error) {
	s := checker.State{PaymentLedger: opts.PaymentLedger, TTLElapsed: opts.TTLElapsed}
	// One REPEATABLE READ transaction, so stock and orders come from the
	// same snapshot even if something is still writing.
	tx, err := conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return s, err
	}
	defer tx.Rollback(ctx)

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

	rows, err = tx.Query(ctx, `
		SELECT idempotency_key, sku, status, stock_version,
		       (extract(epoch FROM created_at) * 1e9)::bigint
		FROM orders ORDER BY created_at`)
	if err != nil {
		return s, err
	}
	s.Orders, err = pgx.CollectRows(rows, func(r pgx.CollectableRow) (checker.Order, error) {
		var o checker.Order
		return o, r.Scan(&o.Key, &o.SKU, &o.Status, &o.StockVersion, &o.CreatedAt)
	})
	return s, err
}
