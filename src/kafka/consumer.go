package kafka

import (
	"context"
	"encoding/json"
	"strings"
	"time"

	"github.com/el10savio/ecommrt/src/pkg/metrics"
	kafkago "github.com/segmentio/kafka-go"
	"go.uber.org/zap"
)

const (
	batchSize    = 100
	batchTimeout = 500 * time.Millisecond
)

// BatchInserter is satisfied by postgres.Store in production and by a mock in tests.
type BatchInserter interface {
	InsertBatch(ctx context.Context, events []OrderEvent) (int64, error)
}

type Consumer struct {
	reader *kafkago.Reader
	logger *zap.Logger
}

func NewConsumer(brokers string, groupID string, logger *zap.Logger) *Consumer {
	r := kafkago.NewReader(kafkago.ReaderConfig{
		Brokers:  strings.Split(brokers, ","),
		Topic:    TopicIngest,
		GroupID:  groupID,
		MinBytes: 1,
		MaxBytes: 10e6,
	})
	logger.Info("kafka consumer initialised",
		zap.String("brokers", brokers),
		zap.String("topic", TopicIngest),
		zap.String("group_id", groupID),
	)
	return &Consumer{reader: r, logger: logger}
}

func (c *Consumer) Run(ctx context.Context, db BatchInserter) error {
	go c.trackLag(ctx)

	for {
		msgs, events := c.collectBatch(ctx)
		if ctx.Err() != nil {
			return nil
		}
		if len(msgs) == 0 {
			continue
		}

		start := time.Now()
		rowsAffected, err := db.InsertBatch(ctx, events)
		metrics.PostgresWriteLatency.Record(ctx, time.Since(start).Seconds())

		if err != nil {
			c.logger.Error("batch insert failed", zap.Int("size", len(events)), zap.Error(err))
			metrics.ConsumerErrors.Add(ctx, int64(len(events)))
			// Do not commit — messages replay on next startup.
			continue
		}

		metrics.EventsConsumed.Add(ctx, int64(len(events)))
		if skipped := int64(len(events)) - rowsAffected; skipped > 0 {
			metrics.DuplicateSkips.Add(ctx, skipped)
		}

		if err := c.reader.CommitMessages(ctx, msgs...); err != nil {
			c.logger.Error("kafka commit failed", zap.Error(err))
		}
	}
}

// collectBatch fetches up to batchSize messages within batchTimeout.
// Messages that fail JSON parsing are committed immediately so they do not
// block the batch; only successfully parsed events are returned for insertion.
func (c *Consumer) collectBatch(ctx context.Context) (msgs []kafkago.Message, events []OrderEvent) {
	deadline := time.Now().Add(batchTimeout)

	for len(events) < batchSize {
		fetchCtx, cancel := context.WithDeadline(ctx, deadline)
		msg, err := c.reader.FetchMessage(fetchCtx)
		cancel()

		if err != nil {
			// Either the deadline elapsed or the parent context was cancelled.
			return
		}

		event, ok := c.parseMessage(msg)
		if !ok {
			// Poison message: commit immediately to advance past it.
			_ = c.reader.CommitMessages(ctx, msg)
			continue
		}

		msgs = append(msgs, msg)
		events = append(events, event)
	}
	return
}

func (c *Consumer) parseMessage(msg kafkago.Message) (OrderEvent, bool) {
	var event OrderEvent
	if err := json.Unmarshal(msg.Value, &event); err != nil {
		c.logger.Error("decode event failed", zap.Error(err), zap.ByteString("value", msg.Value))
		metrics.ConsumerErrors.Add(context.Background(), 1)
		return OrderEvent{}, false
	}
	return event, true
}

func (c *Consumer) trackLag(ctx context.Context) {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			metrics.KafkaLag.Record(ctx, float64(c.reader.Stats().Lag))
		}
	}
}

func (c *Consumer) Close() error {
	return c.reader.Close()
}
