// Package bus carries saga messages over Redpanda. Delivery is at least
// once in both directions: a relay may publish a message twice, and a
// consumer that crashes before committing its offset sees the message again.
// Every handler must therefore be idempotent.
package bus

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Message is one record as a handler sees it. ID is assigned once, when the
// message is written to an outbox, and survives every republish and
// redelivery: it is what a consumer deduplicates on.
type Message struct {
	ID    string
	Topic string
	Key   string
	Value []byte
}

const idHeader = "message-id"

// Record builds the Kafka record for a message. The key decides the
// partition, so every message about one purchase stays in order.
func Record(m Message) *kgo.Record {
	return &kgo.Record{
		Topic:   m.Topic,
		Key:     []byte(m.Key),
		Value:   m.Value,
		Headers: []kgo.RecordHeader{{Key: idHeader, Value: []byte(m.ID)}},
	}
}

func message(r *kgo.Record) Message {
	m := Message{Topic: r.Topic, Key: string(r.Key), Value: r.Value}
	for _, h := range r.Headers {
		if h.Key == idHeader {
			m.ID = string(h.Value)
		}
	}
	return m
}

// EnsureTopics creates topics that do not exist yet.
func EnsureTopics(ctx context.Context, cl *kgo.Client, partitions int32, topics ...string) error {
	resp, err := kadm.NewClient(cl).CreateTopics(ctx, partitions, 1, nil, topics...)
	if err != nil {
		return err
	}
	for _, t := range resp.Sorted() {
		if t.Err != nil && !errors.Is(t.Err, kerr.TopicAlreadyExists) {
			return fmt.Errorf("create topic %s: %w", t.Topic, t.Err)
		}
	}
	return nil
}

// ConsumerOptions configure a group member. InstanceID makes membership
// static: a member that crashes and restarts under the same ID takes its
// partitions back at once instead of after a session timeout and a
// rebalance, so a crash-and-restart costs seconds, not most of a minute.
func ConsumerOptions(group, instanceID string, topics ...string) []kgo.Opt {
	return []kgo.Opt{
		kgo.ConsumerGroup(group),
		kgo.InstanceID(instanceID),
		kgo.ConsumeTopics(topics...),
		kgo.DisableAutoCommit(),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.SessionTimeout(6 * time.Second),
	}
}

// Handler applies one message. Returning an error means "not applied, try
// again"; a handler never skips a message it cannot apply, because skipping
// would drop a step of somebody's purchase.
type Handler func(context.Context, Message) error

// Consume polls until ctx is done. The partitions in each poll are handled
// concurrently, each in its own order, and the offsets are committed only
// after every handler in the poll succeeded. A crash anywhere before the
// commit means redelivery, never loss.
func Consume(ctx context.Context, cl *kgo.Client, handle Handler) error {
	for {
		fetches := cl.PollFetches(ctx)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		fetches.EachError(func(topic string, partition int32, err error) {
			slog.Warn("fetch failed", "topic", topic, "partition", partition, "err", err)
		})
		var wg sync.WaitGroup
		fetches.EachPartition(func(p kgo.FetchTopicPartition) {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for _, r := range p.Records {
					applyUntilDone(ctx, handle, message(r))
				}
			}()
		})
		wg.Wait()
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err := cl.CommitUncommittedOffsets(ctx); err != nil {
			slog.Warn("offset commit failed; the poll will be redelivered", "err", err)
		}
	}
}

func applyUntilDone(ctx context.Context, handle Handler, m Message) {
	backoff := 10 * time.Millisecond
	for {
		err := handle(ctx, m)
		if err == nil || ctx.Err() != nil {
			return
		}
		slog.Warn("message not applied, retrying", "topic", m.Topic, "key", m.Key, "id", m.ID, "err", err)
		select {
		case <-time.After(backoff):
		case <-ctx.Done():
			return
		}
		backoff = min(2*backoff, time.Second)
	}
}
