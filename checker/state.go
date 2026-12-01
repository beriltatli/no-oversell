package checker

// State is the system's final state as read back after a run, independent
// of how any service represents it internally.
type State struct {
	SKUs    []SKU    `json:"skus"`
	Orders  []Order  `json:"orders"`
	Charges []Charge `json:"charges"`
	Refunds []Refund `json:"refunds"`
	// PaymentLedger is false when the system under test has no payment step.
	// Money invariants are then reported SKIP, never PASS.
	PaymentLedger bool `json:"payment_ledger"`
	// AmbiguousKeys are the purchases whose charge the payment provider
	// answered ambiguously at least once: an injected fault whose latency
	// liveness reports apart. Nil when the provider records none.
	AmbiguousKeys []string `json:"ambiguous_keys,omitempty"`
	// TTLElapsed asserts the snapshot was taken after every reservation TTL
	// expired, so any remaining reservation is stuck rather than in flight.
	TTLElapsed bool `json:"ttl_elapsed"`
}

type SKU struct {
	SKU        string `json:"sku"`
	Initial    int    `json:"initial"`
	Available  int    `json:"available"`
	Reserved   int    `json:"reserved"`
	PriceCents int64  `json:"price_cents"`
}

type OrderStatus string

const (
	Pending     OrderStatus = "pending"
	Confirmed   OrderStatus = "confirmed"
	Compensated OrderStatus = "compensated"
)

type Order struct {
	Key    string      `json:"key"`
	SKU    string      `json:"sku"`
	Status OrderStatus `json:"status"`
	// Bucket is the stock shard the unit came from; zero when stock is
	// not sharded.
	Bucket int `json:"bucket"`
	// StockVersion is the version of the stock record that this order's
	// decrement installed. Two orders installing the same version means two
	// writers overwrote each other: a lost update.
	StockVersion int64 `json:"stock_version"`
	// CreatedAt is the insert time in Unix nanoseconds, used only to rank
	// orders when no lost-update witness exists.
	CreatedAt int64 `json:"created_at"`
}

// Charge is a successful charge as the payment provider records it.
type Charge struct {
	ID          string `json:"id"`
	Key         string `json:"key"`
	AmountCents int64  `json:"amount_cents"`
}

type Refund struct {
	ID          string `json:"id"`
	Key         string `json:"key"`
	AmountCents int64  `json:"amount_cents"`
}
