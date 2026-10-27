// Package outbox makes "change state and tell the others" one atomic step.
// A service writes the message it owes the world into its own database in
// the same transaction as the state change; a relay publishes it afterwards.
// A crash between the commit and the publish then delays the message
// instead of losing it.
package outbox

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/jackc/pgx/v5"
)

// Enqueue records msg for publication as part of tx. It is published only
// if tx commits.
func Enqueue(ctx context.Context, tx pgx.Tx, topic, key string, msg any) error {
	payload, err := json.Marshal(msg)
	if err != nil {
		return fmt.Errorf("outbox payload: %w", err)
	}
	_, err = tx.Exec(ctx, `INSERT INTO outbox (topic, key, payload) VALUES ($1, $2, $3)`, topic, key, payload)
	return err
}

// FirstDelivery records, as part of tx, that consumer has applied
// messageID, and reports whether this is the first time. On false the
// caller must change nothing: the effect is already committed. Because the
// record and the effect commit together, a crash can leave both or
// neither, never an effect without its record (applied twice on
// redelivery) or a record without its effect (never applied).
func FirstDelivery(ctx context.Context, tx pgx.Tx, consumer, messageID string) (bool, error) {
	tag, err := tx.Exec(ctx,
		`INSERT INTO processed_messages (consumer, message_id) VALUES ($1, $2) ON CONFLICT DO NOTHING`,
		consumer, messageID)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() == 1, nil
}

// Seen reports whether consumer already applied messageID, outside any
// transaction. It is a shortcut, not a guarantee: only FirstDelivery,
// inside the transaction that applies the effect, decides.
func Seen(ctx context.Context, q interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}, consumer, messageID string) (bool, error) {
	var seen bool
	err := q.QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM processed_messages WHERE consumer = $1 AND message_id = $2)`,
		consumer, messageID).Scan(&seen)
	return seen, err
}
