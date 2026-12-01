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
//
// With fallback (strategy "buckets-fallback") such a purchase moves on to a
// bucket that still holds units, first one no other claim has locked, then
// any, and is told "sold out" only when its read finds every bucket empty.
type Buckets struct {
	pool     *pgxpool.Pool
	counters *Counters
	fallback bool
}

func NewBuckets(pool *pgxpool.Pool, counters *Counters) *Buckets {
	return &Buckets{pool: pool, counters: counters}
}

// NewBucketsWithFallback is Buckets that looks in other buckets before
// answering "sold out".
func NewBucketsWithFallback(pool *pgxpool.Pool, counters *Counters) *Buckets {
	return &Buckets{pool: pool, counters: counters, fallback: true}
}

func (b *Buckets) Name() string {
	if b.fallback {
		return "buckets-fallback"
	}
	return "buckets"
}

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
	if errors.Is(err, pgx.ErrNoRows) && b.fallback {
		err = b.elsewhere(ctx, tx, sku, &claim)
	}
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

// fallbackRounds bounds how often a purchase whose bucket was empty looks
// again after finding nothing it could take while units remained: units
// in flight between claims and releases can keep a read and a lock apart.
const fallbackRounds = 3

// elsewhere takes a unit from another bucket. SKIP LOCKED first, so a
// purchase does not queue behind one it could go around; then a waiting
// lock, which rechecks available > 0 once the lock is granted. A locked
// row that no longer qualifies makes LIMIT 1 return nothing even when
// another bucket has units, so an empty result is checked against the
// shelf and tried again. pgx.ErrNoRows means the shelf was empty.
func (b *Buckets) elsewhere(ctx context.Context, tx pgx.Tx, sku string, claim *Claim) error {
	for range fallbackRounds {
		for _, lock := range []string{"FOR UPDATE SKIP LOCKED", "FOR UPDATE"} {
			err := tx.QueryRow(ctx, `
				UPDATE stock_bucket s
				SET available = s.available - 1, version = s.version + 1
				FROM (SELECT bucket FROM stock_bucket
				      WHERE sku = $1 AND available > 0
				      ORDER BY available DESC, bucket
				      `+lock+` LIMIT 1) pick
				WHERE s.sku = $1 AND s.bucket = pick.bucket
				RETURNING s.bucket, s.version`, sku).Scan(&claim.Bucket, &claim.StockVersion)
			if !errors.Is(err, pgx.ErrNoRows) {
				return err
			}
		}
		var remaining int64
		if err := tx.QueryRow(ctx,
			`SELECT coalesce(sum(available), 0) FROM stock_bucket WHERE sku = $1`, sku,
		).Scan(&remaining); err != nil {
			return err
		}
		if remaining == 0 {
			break
		}
	}
	return pgx.ErrNoRows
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
