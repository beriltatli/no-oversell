package inventory

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Naive reads the stock, checks it in Go, and writes back a value computed
// from what it read. At READ COMMITTED it oversells; at SERIALIZABLE the
// identical code does not, which places correctness in the isolation level
// rather than in the code.
type Naive struct {
	pool     *pgxpool.Pool
	iso      pgx.TxIsoLevel
	retry    Retry
	counters *Counters
}

// NewNaive runs at Postgres's default READ COMMITTED, which is what most
// applications run at without choosing it (refs/02_bailis_2015_feral_concurrency.pdf §4.1).
// It never sees a serialization failure, so it never retries.
func NewNaive(pool *pgxpool.Pool, counters *Counters) *Naive {
	return &Naive{pool: pool, iso: pgx.ReadCommitted, retry: Retry{Attempts: 1}, counters: counters}
}

// NewNaiveSerializable runs the same attempt at SERIALIZABLE. Postgres then
// aborts the second of two transactions that read the same stock and both
// write it, and the abort has to be retried.
func NewNaiveSerializable(pool *pgxpool.Pool, counters *Counters) *Naive {
	return &Naive{pool: pool, iso: pgx.Serializable, retry: DefaultRetry, counters: counters}
}

func (n *Naive) Name() string {
	if n.iso == pgx.Serializable {
		return "naive-serializable"
	}
	return "naive"
}

func (n *Naive) Available(ctx context.Context, sku string) (int64, error) {
	return rowAvailable(ctx, n.pool, sku)
}

func (n *Naive) Claim(ctx context.Context, sku, idempotencyKey string, record RecordFunc) (Claim, error) {
	return n.retry.do(ctx, n.counters, func(ctx context.Context) (Claim, error) {
		return n.attempt(ctx, sku, record)
	})
}

func (n *Naive) attempt(ctx context.Context, sku string, record RecordFunc) (Claim, error) {
	tx, err := n.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: n.iso})
	if err != nil {
		return Claim{}, err
	}
	defer tx.Rollback(ctx)

	var available int
	var version int64
	err = tx.QueryRow(ctx, `SELECT available, version FROM stock WHERE sku = $1`, sku).Scan(&available, &version)
	read := time.Now()
	if errors.Is(err, pgx.ErrNoRows) {
		return Claim{}, ErrUnknownSKU
	}
	if err != nil {
		return Claim{}, err
	}
	if available <= 0 {
		return Claim{}, soldOut(available)
	}

	// By the time this write lands, the check above may be stale: another
	// transaction can have read the same `available`. Under READ COMMITTED
	// the second UPDATE waits for the first's row lock, then overwrites its
	// result with a value computed from the old read. Both commit, both
	// record an order, one unit is gone: a lost update
	// (refs/01_warszawski_bailis_2017_acidrain.pdf §4.2.5, Figure 1b).
	// Under SERIALIZABLE the same UPDATE fails with 40001 instead.
	claim := Claim{SKU: sku, StockVersion: version + 1}
	n.counters.observeWindow(read)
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
