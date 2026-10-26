package inventory

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Optimistic reads without a lock and writes only if nobody else wrote in
// between, detected by the version column. A lost compare-and-set is
// retried from the read, within DefaultRetry.
type Optimistic struct {
	pool     *pgxpool.Pool
	retry    Retry
	counters *Counters
}

func NewOptimistic(pool *pgxpool.Pool, counters *Counters) *Optimistic {
	return &Optimistic{pool: pool, retry: DefaultRetry, counters: counters}
}

func (o *Optimistic) Name() string { return "optimistic" }

func (o *Optimistic) Claim(ctx context.Context, sku, idempotencyKey string, record RecordFunc) (Claim, error) {
	return o.retry.do(ctx, o.counters, func(ctx context.Context) (Claim, error) {
		return o.attempt(ctx, sku, record)
	})
}

func (o *Optimistic) attempt(ctx context.Context, sku string, record RecordFunc) (Claim, error) {
	var available int
	var version int64
	err := o.pool.QueryRow(ctx, `SELECT available, version FROM stock WHERE sku = $1`, sku).Scan(&available, &version)
	if errors.Is(err, pgx.ErrNoRows) {
		return Claim{}, ErrUnknownSKU
	}
	if err != nil {
		return Claim{}, err
	}
	if available <= 0 {
		return Claim{}, ErrSoldOut
	}

	tx, err := o.pool.Begin(ctx)
	if err != nil {
		return Claim{}, err
	}
	defer tx.Rollback(ctx)
	// The version predicate turns the stale read into a no-op instead of a
	// lost update: if anyone committed since the read, no row matches.
	// Under contention this UPDATE first waits for the current holder's row
	// lock, then finds the version moved: optimism still queues, it just
	// queues and then loses.
	claim := Claim{SKU: sku, StockVersion: version + 1}
	tag, err := tx.Exec(ctx,
		`UPDATE stock SET available = $2, version = $3 WHERE sku = $1 AND version = $4`,
		sku, available-1, claim.StockVersion, version)
	if err != nil {
		return Claim{}, err
	}
	if tag.RowsAffected() == 0 {
		return Claim{}, errConflict
	}
	if err := record(ctx, tx, claim); err != nil {
		return Claim{}, fmt.Errorf("record claim: %w", err)
	}
	return claim, tx.Commit(ctx)
}
