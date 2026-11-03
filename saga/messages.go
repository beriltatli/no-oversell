// Package saga runs one purchase across three services that share no
// transaction: inventory reserves a unit, the payment provider charges, and
// the order service decides between confirming and compensating. Every step
// and every compensation is keyed by the purchase's idempotency key, so any
// of them can be repeated after a crash or a redelivery without effect.
//
// In the terms of refs/03_garcia_molina_salem_1987_sagas.pdf §1, reserve and
// charge are the saga's transactions and release and refund their
// compensating transactions. An ambiguous charge is repeated rather than
// compensated: forward recovery (§5), which holds only because the provider
// eventually answers a repeated call definitely. As §7 asks of a saga run
// on top of a database that does not know about sagas, its state is the
// order row, changed only inside transactions, so a restarted order service
// resumes every pending saga from it. Like the paper's sagas it gives no
// isolation: other purchases see a held unit as gone before this saga has
// decided (§1).
package saga

const (
	// InventoryCommands carries the order service's requests to inventory,
	// partitioned by idempotency key: purchases of one SKU are spread over
	// every partition and contend on the stock row, as they would without
	// the bus.
	InventoryCommands = "inventory.commands"
	// InventoryEvents carries inventory's answers back.
	InventoryEvents = "inventory.events"
)

// Kind names a message. Commands ask; events report what was committed.
type Kind string

const (
	Reserve Kind = "reserve"
	Confirm Kind = "confirm"
	Release Kind = "release"

	Reserved Kind = "reserved"
	// Rejected answers Reserve when no unit was taken.
	Rejected Kind = "rejected"
	// Confirmed answers Confirm when the reservation became a sale.
	Confirmed Kind = "confirmed"
	// ConfirmRefused answers Confirm when the reservation was no longer
	// held, which happens when its TTL won the race against the payment.
	ConfirmRefused Kind = "confirm_refused"
	// Released answers Release, whether or not a unit was still held.
	Released Kind = "released"
	// Expired reports that a reservation's TTL ran out and its unit went
	// back to stock.
	Expired Kind = "expired"
)

type Message struct {
	Kind           Kind   `json:"kind"`
	IdempotencyKey string `json:"idempotency_key"`
	SKU            string `json:"sku,omitempty"`
	PriceCents     int64  `json:"price_cents,omitempty"`
	Reason         string `json:"reason,omitempty"`
}
