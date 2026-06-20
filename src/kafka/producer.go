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

type Producer struct {
	writer *kafkago.Writer
	logger *zap.Logger
}

func NewProducer(brokers string, logger *zap.Logger) *Producer {
	w := &kafkago.Writer{
		Addr:         kafkago.TCP(strings.Split(brokers, ",")...),
		Topic:        TopicIngest,
		Balancer:     &kafkago.LeastBytes{},
		RequiredAcks: kafkago.RequireOne,
		Async:        false,
	}
	logger.Info("kafka producer initialised", zap.String("brokers", brokers), zap.String("topic", TopicIngest))
	return &Producer{writer: w, logger: logger}
}

func (p *Producer) Publish(ctx context.Context, event OrderEvent) error {
	payload, err := json.Marshal(event)
	if err != nil {
		return err
	}

	start := time.Now()
	err = p.writer.WriteMessages(ctx, kafkago.Message{
		Key:   []byte(event.OrderID),
		Value: payload,
	})
	metrics.KafkaPublishLatency.Record(ctx, time.Since(start).Seconds())

	if err != nil {
		metrics.PublishErrors.Add(ctx, 1)
		p.logger.Error("kafka publish failed", zap.Error(err))
		return err
	}

	metrics.EventsPublished.Add(ctx, 1)
	return nil
}

func (p *Producer) Close() error {
	return p.writer.Close()
}
