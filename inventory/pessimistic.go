package inventory

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Pessimistic is the naive read-check-write with one change: the read takes
// the row lock. Every buyer of the SKU now queues on that lock, so the check
// cannot go stale before the write.
type Pessimistic struct {
	pool     *pgxpool.Pool
	counters *Counters
}

func NewPessimistic(pool *pgxpool.Pool, counters *Counters) *Pessimistic {
	return &Pessimistic{pool: pool, counters: counters}
}

func (p *Pessimistic) Name() string { return "pessimistic" }

func (p *Pessimistic) Available(ctx context.Context, sku string) (int64, error) {
	return rowAvailable(ctx, p.pool, sku)
}

func (p *Pessimistic) Claim(ctx context.Context, sku, idempotencyKey string, record RecordFunc) (Claim, error) {
	p.counters.Attempts.Add(1)
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return Claim{}, err
	}
	defer tx.Rollback(ctx)

	var available int
	var version int64
	// FOR UPDATE is the fix ACIDRain found only Spree applying correctly to
	// its inventory (refs/01 §4.2.6). The lock is held until commit, which
	// includes the order insert: the critical section is the whole purchase.
	err = tx.QueryRow(ctx, `SELECT available, version FROM stock WHERE sku = $1 FOR UPDATE`, sku).Scan(&available, &version)
	if errors.Is(err, pgx.ErrNoRows) {
		return Claim{}, ErrUnknownSKU
	}
	if err != nil {
		return Claim{}, err
	}
	if available <= 0 {
		return Claim{}, soldOut(available)
	}
	claim := Claim{SKU: sku, StockVersion: version + 1, Attempts: 1}
	if _, err := tx.Exec(ctx,
		`UPDATE stock SET available = $2, version = $3 WHERE sku = $1`,
		sku, available-1, claim.StockVersion); err != nil {
		return Claim{}, err
	}
	if err := record(ctx, tx, claim); err != nil {
		return Claim{}, fmt.Errorf("record claim: %w", err)
	}
	return claim, tx.Commit(ctx)
}
