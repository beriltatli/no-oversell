package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/beriltatli/no-oversell/inventory"
)

// decisionsTopic is the event log of inventory's decisions. The checker
// reads the sold-out ones for no-undersell: the final state shows whether
// units were left unsold, but only the decision shows whether a buyer was
// turned away while they were on the shelf.
const decisionsTopic = "inventory.decisions"

// decision is the record's value. The checker decodes it with a type of
// its own: the JSON is the contract, not this struct.
type decision struct {
	Key       string `json:"idempotency_key"`
	SKU       string `json:"sku"`
	Outcome   string `json:"outcome"`
	Remaining int64  `json:"remaining,omitempty"`
}

// logMode is how an answer relates to its record. sync answers only after
// the broker has acknowledged the record, so no answer exists without one;
// async queues the record and answers at once, so a record still buffered
// when the process dies is lost. Which one ships is decided by measurement
// (LEARNINGS.md, after Phase 6); off exists to measure against.
type logMode string

const (
	logOff   logMode = "off"
	logSync  logMode = "sync"
	logAsync logMode = "async"
)

func parseLogMode(s string) (logMode, error) {
	switch m := logMode(s); m {
	case logOff, logSync, logAsync:
		return m, nil
	}
	return "", fmt.Errorf("DECISION_LOG %q: want off, sync or async", s)
}

type decisionLog struct {
	client *kgo.Client
	mode   logMode
	// Logged and Failed count records the broker acknowledged and records
	// lost; Batches and Bytes, the produce batches written and their
	// uncompressed size, which is the log's cost in flushes and bytes.
	Logged, Failed, Batches, Bytes atomic.Int64
}

// OnProduceBatchWritten implements kgo.HookProduceBatchWritten.
func (l *decisionLog) OnProduceBatchWritten(_ kgo.BrokerMetadata, _ string, _ int32, m kgo.ProduceBatchMetrics) {
	l.Batches.Add(1)
	l.Bytes.Add(int64(m.UncompressedBytes))
}

// record logs the decision behind one answer. Under sync it returns once
// the broker has acknowledged it, and an error means the answer must not
// be given as decided; under async it never blocks, and a full buffer
// drops the record, counted as failed. A nil log writes nothing.
func (l *decisionLog) record(ctx context.Context, key, sku, outcome string, claimErr error) error {
	if l == nil {
		return nil
	}
	d := decision{Key: key, SKU: sku, Outcome: outcome}
	var so *inventory.SoldOut
	if errors.As(claimErr, &so) {
		d.Remaining = so.Remaining
	}
	value, err := json.Marshal(d)
	if err != nil {
		return err
	}
	r := &kgo.Record{Topic: decisionsTopic, Key: []byte(key), Value: value}
	if l.mode == logSync {
		if err := l.client.ProduceSync(ctx, r).FirstErr(); err != nil {
			l.Failed.Add(1)
			return err
		}
		l.Logged.Add(1)
		return nil
	}
	// Not the request's context: the record must outlive the reply.
	l.client.TryProduce(context.Background(), r, func(_ *kgo.Record, err error) {
		if err != nil {
			l.Failed.Add(1)
			slog.Warn("decision not logged", "key", key, "err", err)
			return
		}
		l.Logged.Add(1)
	})
	return nil
}

// soldOut is record for a sold-out rejection, in the signature the saga
// takes.
func (l *decisionLog) soldOut(ctx context.Context, key, sku string, err error) error {
	return l.record(ctx, key, sku, "sold_out", err)
}

func (l *decisionLog) stats() map[string]any {
	if l == nil {
		return map[string]any{"mode": logOff}
	}
	return map[string]any{
		"mode":     l.mode,
		"buffered": l.client.BufferedProduceRecords(),
		"logged":   l.Logged.Load(),
		"failed":   l.Failed.Load(),
		"batches":  l.Batches.Load(),
		"bytes":    l.Bytes.Load(),
	}
}
