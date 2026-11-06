package inventory

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Buckets splits a SKU's units across rows of stock_bucket and sends each
// purchase to one of them. Buyers contend on N row locks instead of one.
//
// A purchase that finds its bucket empty is told "sold out" even if other
// buckets still hold units. That stranded inventory is the price of the
// speed and is counted, not hidden.
type Buckets struct {
	pool     *pgxpool.Pool
	counters *Counters
}

func NewBuckets(pool *pgxpool.Pool, counters *Counters) *Buckets {
	return &Buckets{pool: pool, counters: counters}
}

func (b *Buckets) Name() string { return "buckets" }

func (b *Buckets) Available(ctx context.Context, sku string) (int64, error) {
	var buckets, remaining int64
	if err := b.pool.QueryRow(ctx,
		`SELECT count(*), coalesce(sum(available), 0) FROM stock_bucket WHERE sku = $1`, sku,
	).Scan(&buckets, &remaining); err != nil {
		return 0, err
	}
	if buckets == 0 {
		return 0, ErrUnknownSKU
	}
	return remaining, nil
}

func (b *Buckets) Claim(ctx context.Context, sku, idempotencyKey string, record RecordFunc) (Claim, error) {
	b.counters.Attempts.Add(1)
	tx, err := b.pool.Begin(ctx)
	if err != nil {
		return Claim{}, err
	}
	defer tx.Rollback(ctx)

	// Routing by a hash of the idempotency key sends a retried purchase to
	// the same bucket. The bucket count is read from the table, not from
	// configuration, so the router cannot disagree with the data.
	//
	// The decrement is conditional and atomic: the row lock taken by the
	// UPDATE makes the `available > 0` test and the write one step, so no
	// read can go stale between them.
	claim := Claim{SKU: sku, Attempts: 1}
	err = tx.QueryRow(ctx, `
		UPDATE stock_bucket
		SET available = available - 1, version = version + 1
		WHERE sku = $1
		  AND bucket = $2 % NULLIF((SELECT count(*) FROM stock_bucket WHERE sku = $1), 0)
		  AND available > 0
		RETURNING bucket, version`,
		sku, int64(route(idempotencyKey))).Scan(&claim.Bucket, &claim.StockVersion)
	if errors.Is(err, pgx.ErrNoRows) {
		return Claim{}, b.empty(ctx, tx, sku)
	}
	if err != nil {
		return Claim{}, err
	}
	if err := record(ctx, tx, claim); err != nil {
		return Claim{}, fmt.Errorf("record claim: %w", err)
	}
	return claim, tx.Commit(ctx)
}

// empty explains why no row matched, counting the sold-out answers that
// were given while units remained in other buckets.
func (b *Buckets) empty(ctx context.Context, tx pgx.Tx, sku string) error {
	var buckets, remaining int64
	if err := tx.QueryRow(ctx,
		`SELECT count(*), coalesce(sum(available), 0) FROM stock_bucket WHERE sku = $1`, sku,
	).Scan(&buckets, &remaining); err != nil {
		return err
	}
	if buckets == 0 {
		return ErrUnknownSKU
	}
	if remaining > 0 {
		b.counters.Stranded.Add(1)
	}
	return soldOut(int(remaining))
}

func route(idempotencyKey string) uint32 {
	h := fnv.New32a()
	h.Write([]byte(idempotencyKey))
	return h.Sum32()
}
