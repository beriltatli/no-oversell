package inventory

import (
	"context"

	"github.com/jackc/pgx/v5"
)

func (n *Naive) Release(ctx context.Context, tx pgx.Tx, sku string, _ int, _ string) error {
	return releaseRow(ctx, tx, sku)
}

func (p *Pessimistic) Release(ctx context.Context, tx pgx.Tx, sku string, _ int, _ string) error {
	return releaseRow(ctx, tx, sku)
}

func (o *Optimistic) Release(ctx context.Context, tx pgx.Tx, sku string, _ int, _ string) error {
	return releaseRow(ctx, tx, sku)
}

// Release returns the unit to the bucket it came from, so the bucket counts
// still add up to the SKU's stock.
func (b *Buckets) Release(ctx context.Context, tx pgx.Tx, sku string, bucket int, _ string) error {
	_, err := tx.Exec(ctx,
		`UPDATE stock_bucket SET available = available + 1, version = version + 1 WHERE sku = $1 AND bucket = $2`,
		sku, bucket)
	return err
}
