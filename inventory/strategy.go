// Package inventory holds the stock-claiming strategies compared in this
// repository. Every strategy takes one unit of a SKU for one purchase.
package inventory

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

var (
	// ErrSoldOut is a definite answer: no unit was taken.
	ErrSoldOut = errors.New("sold out")
	// ErrUnknownSKU is a definite answer: the SKU does not exist.
	ErrUnknownSKU = errors.New("unknown sku")
	// ErrContention is a definite answer: every attempt was aborted by a
	// concurrent writer and rolled back, and the retry budget ran out.
	ErrContention = errors.New("gave up after repeated conflicts")
)

// SoldOut is ErrSoldOut carrying what the deciding read saw: the SKU's
// units on the shelf across every bucket. It is written to the event log
// before the answer, so the checker can tell an empty shelf from a buyer
// turned away while units remained.
type SoldOut struct {
	Remaining int64
}

func (e *SoldOut) Error() string        { return fmt.Sprintf("sold out (%d remaining)", e.Remaining) }
func (e *SoldOut) Is(target error) bool { return target == ErrSoldOut }

func soldOut(remaining int) error { return &SoldOut{Remaining: int64(remaining)} }

// Claim is one unit taken from stock.
type Claim struct {
	SKU    string
	Bucket int
	// StockVersion is the version of the stock record that this claim's
	// decrement installed.
	StockVersion int64
	Attempts     int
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
// ErrSoldOut, ErrUnknownSKU and ErrContention mean nothing happened. Any
// other error, including a failed commit, leaves the outcome unknown.
type Strategy interface {
	Name() string
	Claim(ctx context.Context, sku, idempotencyKey string, record RecordFunc) (Claim, error)
	// Release puts back the unit a claim took, as part of tx. It is a
	// compensation, which undoes a step semantically rather than restoring
	// the state before it (refs/03_garcia_molina_salem_1987_sagas.pdf §1):
	// it adds one to the stock as it is now, because other claims ran since
	// the reservation read it. Naive breaks exactly this, writing back a
	// count computed from an earlier read, and loses releases. The caller
	// flips the reservation out of 'reserved' in the same transaction, so a
	// unit is returned at most once however often the release is retried.
	// A strategy whose stock lives outside Postgres cannot join tx and must
	// make its own release idempotent per key instead.
	Release(ctx context.Context, tx pgx.Tx, sku string, bucket int, idempotencyKey string) error
	// Available reads the SKU's units on the shelf, across every bucket,
	// without a lock and without claiming anything. The answer can be stale
	// by the time it is used, so it may turn a buyer away, never sell a unit.
	Available(ctx context.Context, sku string) (int64, error)
}

// rowAvailable reads the single stock row without a lock.
func rowAvailable(ctx context.Context, pool *pgxpool.Pool, sku string) (int64, error) {
	var available int64
	err := pool.QueryRow(ctx, `SELECT available FROM stock WHERE sku = $1`, sku).Scan(&available)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, ErrUnknownSKU
	}
	return available, err
}

// releaseRow returns a unit to the single stock row. The increment is
// relative, so it needs no read and cannot lose a concurrent decrement.
func releaseRow(ctx context.Context, tx pgx.Tx, sku string) error {
	_, err := tx.Exec(ctx, `UPDATE stock SET available = available + 1, version = version + 1 WHERE sku = $1`, sku)
	return err
}

// Counters are cumulative for the life of the process; readers take the
// difference between two snapshots rather than resetting them.
type Counters struct {
	Attempts  atomic.Int64 // transactions or scripts started
	Conflicts atomic.Int64 // attempts aborted by a concurrent writer
	Exhausted atomic.Int64 // claims that gave up after the last retry
	// Stranded counts sold-out answers given while another bucket of the
	// same SKU still held units: the price of sharding.
	Stranded atomic.Int64
	// ReadToWrite sums, over attempts that got as far as writing, the time
	// from reading the stock version to sending the write that depends on
	// it: the window in which another commit makes the read stale.
	ReadToWrite atomic.Int64
	Writes      atomic.Int64
	// Conflicts by cause, for SQLSTATE 40001: the second writer of a row
	// ("concurrent update"), or SERIALIZABLE's check of reads against
	// concurrent writes ("read/write dependencies").
	ConcurrentUpdate atomic.Int64
	Dependency       atomic.Int64
}

func (c *Counters) observeWindow(read time.Time) {
	c.ReadToWrite.Add(int64(time.Since(read)))
	c.Writes.Add(1)
}

type CounterSnapshot struct {
	Attempts  int64 `json:"attempts"`
	Conflicts int64 `json:"conflicts"`
	Exhausted int64 `json:"exhausted"`
	Stranded  int64 `json:"stranded"`
	// ReadToWriteNanos / Writes is the mean stale window.
	ReadToWriteNanos int64 `json:"read_to_write_ns"`
	Writes           int64 `json:"writes"`
	ConcurrentUpdate int64 `json:"serialization_concurrent_update"`
	Dependency       int64 `json:"serialization_dependency"`
}

func (c *Counters) Snapshot() CounterSnapshot {
	return CounterSnapshot{
		Attempts:  c.Attempts.Load(),
		Conflicts: c.Conflicts.Load(),
		Exhausted: c.Exhausted.Load(),
		Stranded:  c.Stranded.Load(),

		ReadToWriteNanos: c.ReadToWrite.Load(),
		Writes:           c.Writes.Load(),
		ConcurrentUpdate: c.ConcurrentUpdate.Load(),
		Dependency:       c.Dependency.Load(),
	}
}

func (s CounterSnapshot) Sub(before CounterSnapshot) CounterSnapshot {
	return CounterSnapshot{
		Attempts:  s.Attempts - before.Attempts,
		Conflicts: s.Conflicts - before.Conflicts,
		Exhausted: s.Exhausted - before.Exhausted,
		Stranded:  s.Stranded - before.Stranded,

		ReadToWriteNanos: s.ReadToWriteNanos - before.ReadToWriteNanos,
		Writes:           s.Writes - before.Writes,
		ConcurrentUpdate: s.ConcurrentUpdate - before.ConcurrentUpdate,
		Dependency:       s.Dependency - before.Dependency,
	}
}
