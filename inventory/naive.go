package inventory

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Naive reads the stock, checks it in Go, and writes back a value computed
// from what it read. It is here because it oversells.
type Naive struct {
	pool *pgxpool.Pool
}

func NewNaive(pool *pgxpool.Pool) *Naive { return &Naive{pool: pool} }

func (n *Naive) Name() string { return "naive" }

func (n *Naive) Claim(ctx context.Context, sku, idempotencyKey string, record RecordFunc) (Claim, error) {
	// Postgres's default isolation, READ COMMITTED, which is what most
	// applications run at without choosing it (refs/02 §4.1).
	tx, err := n.pool.Begin(ctx)
	if err != nil {
		return Claim{}, err
	}
	defer tx.Rollback(ctx)

	var available int
	var version int64
	err = tx.QueryRow(ctx, `SELECT available, version FROM stock WHERE sku = $1`, sku).Scan(&available, &version)
	if errors.Is(err, pgx.ErrNoRows) {
		return Claim{}, ErrUnknownSKU
	}
	if err != nil {
		return Claim{}, err
	}
	if available <= 0 {
		return Claim{}, ErrSoldOut
	}

	// By the time this write lands, the check above may be stale: another
	// transaction can have read the same `available`. Under READ COMMITTED
	// the second UPDATE waits for the first's row lock, then overwrites its
	// result with a value computed from the old read. Both commit, both
	// record an order, one unit is gone: a lost update
	// (refs/01_warszawski_bailis_2017_acidrain.pdf §4.2.5, Figure 1b).
	claim := Claim{SKU: sku, StockVersion: version + 1}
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
