package saga

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/beriltatli/no-oversell/bus"
	"github.com/beriltatli/no-oversell/crashpoint"
	"github.com/beriltatli/no-oversell/outbox"
)

const ordersConsumer = "orders"

// Status is an order's place in the saga. Every transition is a conditional
// UPDATE from one named status, so two events racing for the same order
// (an expiry and a payment, a redelivery and the original) cannot both
// apply: the second finds the status moved and changes nothing.
type Status string

const (
	Reserving   Status = "reserving"
	OrderHeld   Status = "reserved"
	Charging    Status = "charging"
	Paid        Status = "paid"
	Sold        Status = "confirmed"
	Releasing   Status = "releasing"
	Refunding   Status = "refunding"
	SoldOut     Status = "rejected"
	Compensated Status = "compensated"
)

// Terminal reports whether no further transition can happen.
func (s Status) Terminal() bool {
	return s == Sold || s == SoldOut || s == Compensated
}

// Orders orchestrates the saga from the order service.
type Orders struct {
	Pool     *pgxpool.Pool
	Provider *Provider
	Crash    *crashpoint.Points
	// Lease is how long a payment worker holds an order before another may
	// repeat its call; RetryAfter is the pause after an ambiguous answer.
	Lease      time.Duration
	RetryAfter time.Duration

	Duplicates atomic.Int64
	Ambiguous  atomic.Int64

	mu      sync.Mutex
	waiters map[string][]chan struct{}
	work    chan struct{}
}

func NewOrders(pool *pgxpool.Pool, provider *Provider, crash *crashpoint.Points) *Orders {
	return &Orders{
		Pool: pool, Provider: provider, Crash: crash,
		Lease: 5 * time.Second, RetryAfter: 200 * time.Millisecond,
		waiters: map[string][]chan struct{}{},
		work:    make(chan struct{}, 1),
	}
}

// Create starts the saga for a purchase, once per key: a repeated request
// returns the existing order's status and starts nothing.
func (o *Orders) Create(ctx context.Context, key, sku string) (Status, string, error) {
	tx, err := o.Pool.Begin(ctx)
	if err != nil {
		return "", "", err
	}
	defer tx.Rollback(ctx)
	tag, err := tx.Exec(ctx, `
		INSERT INTO orders (idempotency_key, sku, status) VALUES ($1, $2, 'reserving')
		ON CONFLICT (idempotency_key) DO NOTHING`, key, sku)
	if err != nil {
		return "", "", err
	}
	if tag.RowsAffected() == 1 {
		if err := outbox.Enqueue(ctx, tx, InventoryCommands, key, Message{Kind: Reserve, IdempotencyKey: key, SKU: sku}); err != nil {
			return "", "", err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return "", "", err
	}
	// The order and its Reserve command are committed; nobody has been
	// told. A crash here is the case the outbox is for.
	o.Crash.Hit("order.create", "key", key)
	return o.Status(ctx, key)
}

// Status reads an order's status and the reason for a failed one.
func (o *Orders) Status(ctx context.Context, key string) (Status, string, error) {
	var s Status
	var reason *string
	err := o.Pool.QueryRow(ctx, `SELECT status, reason FROM orders WHERE idempotency_key = $1`, key).Scan(&s, &reason)
	if err != nil {
		return "", "", err
	}
	if reason == nil {
		return s, "", nil
	}
	return s, *reason, nil
}

// Wait returns once the order is terminal or ctx is done, whichever comes
// first, with the latest status either way. Every transition into a
// terminal status happens in this process and notifies; subscribing before
// reading closes the gap in which one could be missed, so waiting needs no
// polling.
func (o *Orders) Wait(ctx context.Context, key string) (Status, string, error) {
	for {
		ch := o.subscribe(key)
		s, reason, err := o.Status(ctx, key)
		if err != nil || s.Terminal() {
			o.unsubscribe(key, ch)
			return s, reason, err
		}
		select {
		case <-ch:
		case <-ctx.Done():
			o.unsubscribe(key, ch)
			return s, reason, nil
		}
	}
}

func (o *Orders) subscribe(key string) chan struct{} {
	ch := make(chan struct{})
	o.mu.Lock()
	o.waiters[key] = append(o.waiters[key], ch)
	o.mu.Unlock()
	return ch
}

func (o *Orders) unsubscribe(key string, ch chan struct{}) {
	o.mu.Lock()
	defer o.mu.Unlock()
	list := o.waiters[key]
	for i, c := range list {
		if c == ch {
			o.waiters[key] = append(list[:i], list[i+1:]...)
			break
		}
	}
	if len(o.waiters[key]) == 0 {
		delete(o.waiters, key)
	}
}

func (o *Orders) notify(key string) {
	o.mu.Lock()
	list := o.waiters[key]
	delete(o.waiters, key)
	o.mu.Unlock()
	for _, ch := range list {
		close(ch)
	}
}

func (o *Orders) wake() {
	select {
	case o.work <- struct{}{}:
	default:
	}
}

// Handle applies one inventory event to the order it is about.
func (o *Orders) Handle(ctx context.Context, m bus.Message) error {
	var msg Message
	if err := json.Unmarshal(m.Value, &msg); err != nil {
		slog.Error("dropping malformed message", "id", m.ID, "err", err)
		return nil
	}
	seen, err := outbox.Seen(ctx, o.Pool, ordersConsumer, m.ID)
	if err != nil {
		return err
	}
	if seen {
		o.absorbed(m)
		return nil
	}
	var from, to Status
	var price int64
	switch msg.Kind {
	case Reserved:
		from, to, price = Reserving, OrderHeld, msg.PriceCents
	case Rejected:
		from, to = Reserving, SoldOut
	case Expired:
		// Only an order nobody has started charging gives up here. One in
		// Charging carries on; if its charge succeeds, inventory refuses the
		// confirmation and the money goes back.
		from, to = OrderHeld, Compensated
		msg.Reason = "expired"
	case Confirmed:
		from, to = Paid, Sold
	case ConfirmRefused:
		from, to = Paid, Refunding
		msg.Reason = "reservation " + msg.Reason
	case Released:
		from, to = Releasing, Compensated
	default:
		slog.Error("dropping message of unknown kind", "id", m.ID, "kind", msg.Kind)
		return nil
	}
	tx, err := o.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	first, err := outbox.FirstDelivery(ctx, tx, ordersConsumer, m.ID)
	if err != nil {
		return err
	}
	if !first {
		o.absorbed(m)
		return nil
	}
	if _, err := advance(ctx, tx, msg.IdempotencyKey, from, to, msg.Reason, price); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return err
	}
	o.Crash.Hit("order.event", "key", msg.IdempotencyKey)
	o.settled(msg.IdempotencyKey, to)
	return nil
}

// absorbed counts and logs a delivery recognised as already applied. The log
// line outlives a crash; the counter does not.
func (o *Orders) absorbed(m bus.Message) {
	o.Duplicates.Add(1)
	slog.Info("duplicate delivery absorbed", "consumer", ordersConsumer, "message_id", m.ID, "key", m.Key)
}

func (o *Orders) settled(key string, to Status) {
	switch {
	case to.Terminal():
		o.notify(key)
	case to == OrderHeld || to == Refunding:
		o.wake()
	}
}

// advance moves an order from one status to the next, or does nothing if
// it is no longer in from.
func advance(ctx context.Context, tx pgx.Tx, key string, from, to Status, reason string, price int64) (bool, error) {
	tag, err := tx.Exec(ctx, `
		UPDATE orders SET status = $3,
			reason = coalesce(nullif($4, ''), reason),
			price_cents = coalesce(nullif($5::bigint, 0), price_cents),
			lease_until = NULL, updated_at = clock_timestamp()
		WHERE idempotency_key = $1 AND status = $2`, key, from, to, reason, price)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() == 1, nil
}

// RunPayments runs workers that charge held orders and refund refused ones,
// until ctx is done. One dispatcher leases work for all of them, so an idle
// service costs one query per poll, not one per worker.
func (o *Orders) RunPayments(ctx context.Context, workers int) error {
	jobs := make(chan payJob)
	free := make(chan struct{}, workers)
	var wg sync.WaitGroup
	for range workers {
		free <- struct{}{}
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := range jobs {
				if err := o.pay(ctx, j); err != nil && ctx.Err() == nil {
					slog.Warn("payment step failed", "key", j.key, "err", err)
				}
				free <- struct{}{}
			}
		}()
	}
	defer wg.Wait()
	defer close(jobs)
	for ctx.Err() == nil {
		n := len(free)
		if n == 0 {
			// Every worker is busy: wait for one to finish.
			select {
			case <-free:
				free <- struct{}{}
			case <-ctx.Done():
			}
			continue
		}
		batch, err := o.take(ctx, n)
		if err != nil && ctx.Err() == nil {
			slog.Warn("taking payment work failed", "err", err)
		}
		for _, j := range batch {
			<-free
			jobs <- j
		}
		if len(batch) == 0 {
			select {
			case <-o.work:
			case <-time.After(50 * time.Millisecond):
			case <-ctx.Done():
			}
		}
	}
	return ctx.Err()
}

type payJob struct {
	key    string
	status Status
	price  int64
}

// take leases up to n orders that need a payment call. A held order
// becomes Charging in the same statement, before any money moves: from then
// on a crash leaves a record that a charge may be in flight, and whoever
// picks the order up next repeats the call under the same key instead of
// abandoning it.
func (o *Orders) take(ctx context.Context, n int) ([]payJob, error) {
	rows, err := o.Pool.Query(ctx, `
		WITH picked AS (
			SELECT idempotency_key FROM orders
			WHERE status IN ('reserved', 'charging', 'refunding')
			  AND (lease_until IS NULL OR lease_until < clock_timestamp())
			ORDER BY updated_at LIMIT $1 FOR UPDATE SKIP LOCKED)
		UPDATE orders o SET
			status = CASE WHEN o.status = 'reserved' THEN 'charging' ELSE o.status END,
			lease_until = clock_timestamp() + $2::interval, updated_at = clock_timestamp()
		FROM picked WHERE o.idempotency_key = picked.idempotency_key
		RETURNING o.idempotency_key, o.status, o.price_cents`, n, o.Lease.String())
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (payJob, error) {
		var j payJob
		return j, r.Scan(&j.key, &j.status, &j.price)
	})
}

func (o *Orders) pay(ctx context.Context, j payJob) error {
	switch j.status {
	case Charging:
		outcome, err := o.Provider.Charge(ctx, j.key, j.price)
		if err != nil {
			return o.retryLater(ctx, j, err)
		}
		if outcome == Declined {
			return o.step(ctx, j.key, Charging, Releasing, "declined", &Message{Kind: Release, IdempotencyKey: j.key})
		}
		if err := o.step(ctx, j.key, Charging, Paid, "", &Message{Kind: Confirm, IdempotencyKey: j.key}); err != nil {
			return err
		}
		o.Crash.Hit("order.paid", "key", j.key)
		return nil
	case Refunding:
		if _, err := o.Provider.Refund(ctx, j.key, j.price); err != nil {
			return o.retryLater(ctx, j, err)
		}
		return o.step(ctx, j.key, Refunding, Compensated, "", nil)
	}
	return nil
}

// retryLater shortens the lease after an ambiguous answer: the call may or
// may not have taken effect, and only repeating it under the same key can
// find out.
func (o *Orders) retryLater(ctx context.Context, j payJob, cause error) error {
	o.Ambiguous.Add(1)
	_, err := o.Pool.Exec(ctx, `
		UPDATE orders SET lease_until = clock_timestamp() + $3::interval
		WHERE idempotency_key = $1 AND status = $2`, j.key, j.status, o.RetryAfter.String())
	return errors.Join(cause, err)
}

func (o *Orders) step(ctx context.Context, key string, from, to Status, reason string, command *Message) error {
	tx, err := o.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	moved, err := advance(ctx, tx, key, from, to, reason, 0)
	if err != nil || !moved {
		return err
	}
	if command != nil {
		if err := outbox.Enqueue(ctx, tx, InventoryCommands, key, command); err != nil {
			return err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return err
	}
	o.settled(key, to)
	return nil
}
