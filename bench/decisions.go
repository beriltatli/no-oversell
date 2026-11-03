package bench

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/beriltatli/no-oversell/checker"
)

// DecisionsTopic is where inventory logs every sold-out decision before
// answering. The harness knows its name and record format, not the code
// that writes it, like the snapshot knows schemas.
const DecisionsTopic = "inventory.decisions"

// topicMark is the end offset of every partition of a topic: what a run's
// records are read after. Topics outlive runs; the mark is what scopes one
// to a run.
type topicMark map[int32]int64

func (h *Harness) markTopic(ctx context.Context, topic string) (topicMark, error) {
	ends, err := h.admin.ListEndOffsets(ctx, topic)
	if err != nil {
		return nil, err
	}
	mark := topicMark{}
	var perr error
	ends.Each(func(o kadm.ListedOffset) {
		if o.Err != nil {
			perr = fmt.Errorf("%s partition %d: %w", topic, o.Partition, o.Err)
		}
		mark[o.Partition] = o.Offset
	})
	if len(mark) == 0 && perr == nil {
		perr = fmt.Errorf("topic %s has no partitions: is inventory running with brokers?", topic)
	}
	return mark, perr
}

func (h *Harness) markDecisions(ctx context.Context) (topicMark, error) {
	return h.markTopic(ctx, DecisionsTopic)
}

// recordsBetween reads every record of topic from mark up to end, in log
// order per partition, and decodes each into a T.
func recordsBetween[T any](ctx context.Context, brokers string, topic string, mark, end topicMark) ([]T, error) {
	parts := map[int32]kgo.Offset{}
	var want int64
	for p, e := range end {
		if e > mark[p] {
			parts[p] = kgo.NewOffset().At(mark[p])
			want += e - mark[p]
		}
	}
	out := []T{}
	if want == 0 {
		return out, nil
	}
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: parts}))
	if err != nil {
		return nil, err
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	for int64(len(out)) < want {
		fetches := cl.PollFetches(ctx)
		if err := ctx.Err(); err != nil {
			return nil, fmt.Errorf("read %d of %d records of %s: %w", len(out), want, topic, err)
		}
		if errs := fetches.Errors(); len(errs) > 0 {
			return nil, fmt.Errorf("read %s: %w", topic, errs[0].Err)
		}
		var derr error
		fetches.EachRecord(func(r *kgo.Record) {
			if r.Offset >= end[r.Partition] {
				return
			}
			var v T
			if err := json.Unmarshal(r.Value, &v); err != nil {
				derr = fmt.Errorf("%s at %d/%d: %w", topic, r.Partition, r.Offset, err)
			}
			out = append(out, v)
		})
		if derr != nil {
			return nil, derr
		}
	}
	return out, nil
}

func writeJSONLines[T any](path string, records []T) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()
	enc := json.NewEncoder(f)
	for _, r := range records {
		if err := enc.Encode(r); err != nil {
			return err
		}
	}
	return nil
}

// decisionsSince reads every decision logged after mark, in log order per
// partition, and writes them to runDir/decisions.jsonl beside the history.
// Inventory answers before its record is acknowledged, so the end offsets
// are taken only once its producer has nothing left buffered; a record it
// dropped is missing for good, and the checker reports its answer as
// unlogged.
func (h *Harness) decisionsSince(ctx context.Context, mark topicMark, runDir string) ([]checker.Decision, error) {
	if err := h.awaitDecisionsFlushed(ctx); err != nil {
		return nil, err
	}
	end, err := h.markDecisions(ctx)
	if err != nil {
		return nil, err
	}
	decisions, err := recordsBetween[checker.Decision](ctx, h.Brokers, DecisionsTopic, mark, end)
	if err != nil {
		return nil, err
	}
	return decisions, writeJSONLines(filepath.Join(runDir, "decisions.jsonl"), decisions)
}

// InventoryEventsTopic is where inventory's outbox relay publishes what it
// committed, the events the order service acts on.
const InventoryEventsTopic = "inventory.events"

// inventoryEventsSince reads every inventory event published after mark and
// writes them to runDir/inventory_events.jsonl. It is called once the saga
// has come to rest, when the outbox has nothing left to publish, so the end
// offsets cover every event the run committed.
func (h *Harness) inventoryEventsSince(ctx context.Context, mark topicMark, runDir string) ([]checker.InventoryEvent, error) {
	end, err := h.markTopic(ctx, InventoryEventsTopic)
	if err != nil {
		return nil, err
	}
	events, err := recordsBetween[checker.InventoryEvent](ctx, h.Brokers, InventoryEventsTopic, mark, end)
	if err != nil {
		return nil, err
	}
	return events, writeJSONLines(filepath.Join(runDir, "inventory_events.jsonl"), events)
}

func (h *Harness) awaitDecisionsFlushed(ctx context.Context) error {
	deadline := time.Now().Add(time.Minute)
	for {
		s, err := h.stats(ctx)
		if err != nil {
			return err
		}
		if s.Decisions.Buffered == 0 {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("inventory still buffers %d decisions after a minute", s.Decisions.Buffered)
		}
		select {
		case <-time.After(50 * time.Millisecond):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// compact keeps one status and a violation count per check, for results/.
func compact(results []checker.Result) map[string]Verdict {
	v := make(map[string]Verdict)
	for _, res := range results {
		v[res.Invariant] = Verdict{Status: res.Status, Violations: len(res.Violations)}
	}
	return v
}
