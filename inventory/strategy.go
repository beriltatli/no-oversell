// Package inventory holds the stock-claiming strategies compared in this
// repository. Every strategy takes one unit of a SKU for one purchase.
package inventory

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
)

var (
	// ErrSoldOut is a definite answer: no unit was taken.
	ErrSoldOut = errors.New("sold out")
	// ErrUnknownSKU is a definite answer: the SKU does not exist.
	ErrUnknownSKU = errors.New("unknown sku")
)

// Claim is one unit taken from stock.
type Claim struct {
	SKU string
	// StockVersion is the version of the stock record that this claim's
	// decrement installed.
	StockVersion int64
}

// RecordFunc persists whatever a successful claim pays for, usually the
// order row. It runs inside tx.
type RecordFunc func(ctx context.Context, tx pgx.Tx, c Claim) error

// Strategy takes one unit of sku for the purchase keyed by idempotencyKey.
//
// Strategies that keep stock in Postgres run record in the same transaction
// as the decrement, so the unit and the order commit or vanish together.
// A strategy whose stock lives elsewhere cannot offer that, and its record
// call is a second, separate write.
//
// ErrSoldOut and ErrUnknownSKU mean nothing happened. Any other error,
// including a failed commit, leaves the outcome unknown.
type Strategy interface {
	Name() string
	Claim(ctx context.Context, sku, idempotencyKey string, record RecordFunc) (Claim, error)
}
