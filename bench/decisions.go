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

// decisionMark is the end offset of every partition of the decisions
// topic: what a run's decisions are read after. The topic outlives runs;
// the mark is what scopes it to one.
type decisionMark map[int32]int64

func (h *Harness) markDecisions(ctx context.Context) (decisionMark, error) {
	ends, err := h.admin.ListEndOffsets(ctx, DecisionsTopic)
	if err != nil {
		return nil, err
	}
	mark := decisionMark{}
	var perr error
	ends.Each(func(o kadm.ListedOffset) {
		if o.Err != nil {
			perr = fmt.Errorf("decisions partition %d: %w", o.Partition, o.Err)
		}
		mark[o.Partition] = o.Offset
	})
	if len(mark) == 0 && perr == nil {
		perr = fmt.Errorf("topic %s has no partitions: is inventory running with brokers?", DecisionsTopic)
	}
	return mark, perr
}

// decisionsSince reads every decision logged after mark, in log order per
// partition, and writes them to runDir/decisions.jsonl beside the history.
// Inventory answers before its record is acknowledged, so the end offsets
// are taken only once its producer has nothing left buffered; a record it
// dropped is missing for good, and the checker reports its answer as
// unlogged.
func (h *Harness) decisionsSince(ctx context.Context, mark decisionMark, runDir string) ([]checker.Decision, error) {
	if err := h.awaitDecisionsFlushed(ctx); err != nil {
		return nil, err
	}
	end, err := h.markDecisions(ctx)
	if err != nil {
		return nil, err
	}
	parts := map[int32]kgo.Offset{}
	var want int64
	for p, e := range end {
		if e > mark[p] {
			parts[p] = kgo.NewOffset().At(mark[p])
			want += e - mark[p]
		}
	}
	decisions := []checker.Decision{}
	if want > 0 {
		cl, err := kgo.NewClient(kgo.SeedBrokers(h.Brokers),
			kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{DecisionsTopic: parts}))
		if err != nil {
			return nil, err
		}
		defer cl.Close()
		ctx, cancel := context.WithTimeout(ctx, time.Minute)
		defer cancel()
		for int64(len(decisions)) < want {
			fetches := cl.PollFetches(ctx)
			if err := ctx.Err(); err != nil {
				return nil, fmt.Errorf("read %d of %d decisions: %w", len(decisions), want, err)
			}
			if errs := fetches.Errors(); len(errs) > 0 {
				return nil, fmt.Errorf("read decisions: %w", errs[0].Err)
			}
			var derr error
			fetches.EachRecord(func(r *kgo.Record) {
				if r.Offset >= end[r.Partition] {
					return
				}
				var d checker.Decision
				if err := json.Unmarshal(r.Value, &d); err != nil {
					derr = fmt.Errorf("decision at %d/%d: %w", r.Partition, r.Offset, err)
				}
				decisions = append(decisions, d)
			})
			if derr != nil {
				return nil, derr
			}
		}
	}
	f, err := os.Create(filepath.Join(runDir, "decisions.jsonl"))
	if err != nil {
		return nil, err
	}
	defer f.Close()
	enc := json.NewEncoder(f)
	for _, d := range decisions {
		if err := enc.Encode(d); err != nil {
			return nil, err
		}
	}
	return decisions, nil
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
