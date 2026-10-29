package saga

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/beriltatli/no-oversell/bus"
	"github.com/beriltatli/no-oversell/crashpoint"
	"github.com/beriltatli/no-oversell/inventory"
	"github.com/beriltatli/no-oversell/outbox"
)

const inventoryConsumer = "inventory"

// Reservations is inventory's side of the saga: it turns commands into
// reservations held against stock, and returns the units whose TTL runs out.
type Reservations struct {
	Pool     *pgxpool.Pool
	Strategy inventory.Strategy
	TTL      time.Duration
	Crash    *crashpoint.Points
	// LogSoldOut, if set, writes the decision behind a sold-out rejection
	// to the event log before the rejection is committed.
	LogSoldOut func(ctx context.Context, key, sku string, soldOut error) error

	// Duplicates counts deliveries recognised as already applied.
	Duplicates atomic.Int64
	Expired    atomic.Int64
}

// errAlreadyApplied rolls back a transaction that found its message already
// applied, undoing whatever the strategy did in it.
var errAlreadyApplied = errors.New("message already applied")

func (s *Reservations) Handle(ctx context.Context, m bus.Message) error {
	var msg Message
	if err := json.Unmarshal(m.Value, &msg); err != nil {
		slog.Error("dropping malformed message", "id", m.ID, "err", err)
		return nil
	}
	// Per-partition order makes this read safe as a shortcut: an earlier
	// delivery of the same message has finished before this one starts.
	// FirstDelivery in the applying transaction remains the guarantee.
	seen, err := outbox.Seen(ctx, s.Pool, inventoryConsumer, m.ID)
	if err != nil {
		return err
	}
	if seen {
		s.absorbed(m)
		return nil
	}
	switch msg.Kind {
	case Reserve:
		err = s.reserve(ctx, m.ID, msg)
	case Confirm:
		err = s.confirm(ctx, m.ID, msg)
	case Release:
		err = s.release(ctx, m.ID, msg)
	default:
		slog.Error("dropping message of unknown kind", "id", m.ID, "kind", msg.Kind)
		return nil
	}
	if errors.Is(err, errAlreadyApplied) {
		s.absorbed(m)
		return nil
	}
	return err
}

// absorbed counts and logs a delivery recognised as already applied. The log
// line outlives a crash; the counter does not.
func (s *Reservations) absorbed(m bus.Message) {
	s.Duplicates.Add(1)
	slog.Info("duplicate delivery absorbed", "consumer", inventoryConsumer, "message_id", m.ID, "key", m.Key)
}

func (s *Reservations) reserve(ctx context.Context, messageID string, msg Message) error {
	var price int64
	_, err := s.Strategy.Claim(ctx, msg.SKU, msg.IdempotencyKey, func(ctx context.Context, tx pgx.Tx, c inventory.Claim) error {
		first, err := outbox.FirstDelivery(ctx, tx, inventoryConsumer, messageID)
		if err != nil {
			return err
		}
		if !first {
			return errAlreadyApplied
		}
		if err := tx.QueryRow(ctx, `SELECT price_cents FROM stock WHERE sku = $1`, c.SKU).Scan(&price); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO reservations (idempotency_key, sku, bucket, stock_version, status, expires_at)
			VALUES ($1, $2, $3, $4, 'reserved', clock_timestamp() + $5::interval)`,
			msg.IdempotencyKey, c.SKU, c.Bucket, c.StockVersion, s.TTL.String()); err != nil {
			return err
		}
		return outbox.Enqueue(ctx, tx, InventoryEvents, msg.IdempotencyKey, Message{
			Kind: Reserved, IdempotencyKey: msg.IdempotencyKey, SKU: c.SKU, PriceCents: price,
		})
	})
	var reason string
	switch {
	case err == nil:
		s.Crash.Hit("inventory.reserve", "key", msg.IdempotencyKey)
		return nil
	case errors.Is(err, inventory.ErrSoldOut):
		reason = "sold_out"
		if s.LogSoldOut != nil {
			// Unlogged, the command is redelivered and decided again; the
			// checker judges the last decision for a key.
			if err := s.LogSoldOut(ctx, msg.IdempotencyKey, msg.SKU, err); err != nil {
				return err
			}
		}
	case errors.Is(err, inventory.ErrUnknownSKU):
		reason = "unknown_sku"
	case isUniqueViolation(err):
		// A reservation for this key came from another message; that one
		// already answered. This attempt's decrement rolled back with it.
		return errAlreadyApplied
	default:
		// ErrContention included: the order is still waiting for an answer,
		// and a later attempt may find the row quieter.
		return err
	}
	return s.inTx(ctx, messageID, func(tx pgx.Tx) error {
		return outbox.Enqueue(ctx, tx, InventoryEvents, msg.IdempotencyKey, Message{
			Kind: Rejected, IdempotencyKey: msg.IdempotencyKey, SKU: msg.SKU, Reason: reason,
		})
	})
}

// confirm turns the reservation into a sale only if it is still held. If
// the TTL got there first the unit is already back on the shelf, possibly
// sold to someone else, and the answer is a refusal the order service must
// compensate for.
func (s *Reservations) confirm(ctx context.Context, messageID string, msg Message) error {
	err := s.inTx(ctx, messageID, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `
			UPDATE reservations SET status = 'confirmed'
			WHERE idempotency_key = $1 AND status = 'reserved'`, msg.IdempotencyKey)
		if err != nil {
			return err
		}
		status := "confirmed"
		if tag.RowsAffected() == 0 {
			// A separate statement, so it sees whatever the UPDATE waited
			// for: an expiry that held the row lock has committed by now.
			err := tx.QueryRow(ctx, `SELECT status FROM reservations WHERE idempotency_key = $1`, msg.IdempotencyKey).Scan(&status)
			if errors.Is(err, pgx.ErrNoRows) {
				status = "missing"
			} else if err != nil {
				return err
			}
		}
		reply := Message{Kind: Confirmed, IdempotencyKey: msg.IdempotencyKey}
		if status != "confirmed" {
			reply = Message{Kind: ConfirmRefused, IdempotencyKey: msg.IdempotencyKey, Reason: status}
		}
		return outbox.Enqueue(ctx, tx, InventoryEvents, msg.IdempotencyKey, reply)
	})
	if err == nil {
		s.Crash.Hit("inventory.confirm", "key", msg.IdempotencyKey)
	}
	return err
}

func (s *Reservations) release(ctx context.Context, messageID string, msg Message) error {
	return s.inTx(ctx, messageID, func(tx pgx.Tx) error {
		var sku string
		var bucket int
		err := tx.QueryRow(ctx, `
			UPDATE reservations SET status = 'released'
			WHERE idempotency_key = $1 AND status = 'reserved'
			RETURNING sku, bucket`, msg.IdempotencyKey).Scan(&sku, &bucket)
		switch {
		case err == nil:
			if err := s.Strategy.Release(ctx, tx, sku, bucket, msg.IdempotencyKey); err != nil {
				return err
			}
		case !errors.Is(err, pgx.ErrNoRows):
			return err
		}
		return outbox.Enqueue(ctx, tx, InventoryEvents, msg.IdempotencyKey, Message{Kind: Released, IdempotencyKey: msg.IdempotencyKey})
	})
}

func (s *Reservations) inTx(ctx context.Context, messageID string, apply func(pgx.Tx) error) error {
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	first, err := outbox.FirstDelivery(ctx, tx, inventoryConsumer, messageID)
	if err != nil {
		return err
	}
	if !first {
		return errAlreadyApplied
	}
	if err := apply(tx); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// RunExpiry returns the units of reservations whose TTL has passed, every
// interval, until ctx is done.
func (s *Reservations) RunExpiry(ctx context.Context, interval time.Duration) error {
	for {
		n, err := s.expire(ctx)
		if err != nil && ctx.Err() == nil {
			slog.Warn("expiry failed", "err", err)
		}
		if n == expiryBatch {
			continue
		}
		select {
		case <-time.After(interval):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

const expiryBatch = 100

// expire flips reservations to 'expired' with the same conditional update
// confirm uses, so for each reservation exactly one of them wins; the unit
// goes back in the same transaction as the flip.
func (s *Reservations) expire(ctx context.Context) (int, error) {
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(ctx)
	rows, err := tx.Query(ctx, `
		UPDATE reservations SET status = 'expired'
		WHERE idempotency_key IN (
			SELECT idempotency_key FROM reservations
			WHERE status = 'reserved' AND expires_at < clock_timestamp()
			ORDER BY expires_at LIMIT $1 FOR UPDATE SKIP LOCKED)
		RETURNING idempotency_key, sku, bucket`, expiryBatch)
	if err != nil {
		return 0, err
	}
	type expired struct {
		key, sku string
		bucket   int
	}
	var batch []expired
	for rows.Next() {
		var e expired
		if err := rows.Scan(&e.key, &e.sku, &e.bucket); err != nil {
			return 0, err
		}
		batch = append(batch, e)
	}
	if err := rows.Err(); err != nil {
		return 0, err
	}
	for _, e := range batch {
		if err := s.Strategy.Release(ctx, tx, e.sku, e.bucket, e.key); err != nil {
			return 0, fmt.Errorf("release %s: %w", e.key, err)
		}
		if err := outbox.Enqueue(ctx, tx, InventoryEvents, e.key, Message{Kind: Expired, IdempotencyKey: e.key, SKU: e.sku}); err != nil {
			return 0, err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, err
	}
	s.Expired.Add(int64(len(batch)))
	return len(batch), nil
}

func isUniqueViolation(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "23505"
}
