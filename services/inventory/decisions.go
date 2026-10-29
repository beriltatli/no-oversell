package main

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/beriltatli/no-oversell/inventory"
)

// decisionsTopic is the event log of sold-out decisions the checker reads
// for no-undersell. The final state shows whether units were left unsold;
// only the decision shows whether a buyer was turned away while they
// were on the shelf.
const decisionsTopic = "inventory.decisions"

// decision is the record's value. The checker decodes it with a type of
// its own: the JSON is the contract, not this struct.
type decision struct {
	Key       string `json:"idempotency_key"`
	SKU       string `json:"sku"`
	Outcome   string `json:"outcome"`
	Remaining int64  `json:"remaining"`
}

type decisionLog struct {
	client *kgo.Client
}

// soldOut writes the decision behind a sold-out answer and returns once
// the broker has acknowledged it. Callers answer only after it returns
// nil, as the load generator records an invoke before sending, so no
// sold-out answer exists without its record. A nil log writes nothing.
func (l *decisionLog) soldOut(ctx context.Context, key, sku string, err error) error {
	if l == nil {
		return nil
	}
	d := decision{Key: key, SKU: sku, Outcome: "sold_out"}
	var so *inventory.SoldOut
	if errors.As(err, &so) {
		d.Remaining = so.Remaining
	}
	value, err := json.Marshal(d)
	if err != nil {
		return err
	}
	return l.client.ProduceSync(ctx, &kgo.Record{Topic: decisionsTopic, Key: []byte(key), Value: value}).FirstErr()
}
