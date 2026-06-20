package metrics

import (
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"
)

var (
	EventsPublished      metric.Int64Counter
	KafkaPublishLatency  metric.Float64Histogram
	PublishErrors        metric.Int64Counter
	EventsConsumed       metric.Int64Counter
	PostgresWriteLatency metric.Float64Histogram
	DuplicateSkips       metric.Int64Counter
	KafkaLag             metric.Float64Gauge
	ConsumerErrors       metric.Int64Counter
)

func init() {
	_ = Init(otel.GetMeterProvider().Meter("ecommrt"))
}

// Init wires the package-level instruments to the given meter. Call this once
// after the real MeterProvider is configured; until then the init() no-op
// instruments absorb any early calls safely.
func Init(meter metric.Meter) (err error) {
	if EventsPublished, err = meter.Int64Counter("producer.events.published",
		metric.WithDescription("Total Kafka messages successfully published"),
	); err != nil {
		return
	}
	if KafkaPublishLatency, err = meter.Float64Histogram("producer.kafka.publish.latency",
		metric.WithDescription("Latency of Kafka publish calls"),
		metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5),
	); err != nil {
		return
	}
	if PublishErrors, err = meter.Int64Counter("producer.publish.errors",
		metric.WithDescription("Total Kafka publish errors"),
	); err != nil {
		return
	}
	if EventsConsumed, err = meter.Int64Counter("consumer.events.consumed",
		metric.WithDescription("Total Kafka messages consumed"),
	); err != nil {
		return
	}
	if PostgresWriteLatency, err = meter.Float64Histogram("consumer.postgres.write.latency",
		metric.WithDescription("Latency of Postgres insert calls"),
		metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5),
	); err != nil {
		return
	}
	if DuplicateSkips, err = meter.Int64Counter("consumer.duplicate.skips",
		metric.WithDescription("Total duplicate events skipped via ON CONFLICT DO NOTHING"),
	); err != nil {
		return
	}
	if KafkaLag, err = meter.Float64Gauge("consumer.kafka.lag",
		metric.WithDescription("Difference between latest and committed Kafka offset"),
	); err != nil {
		return
	}
	if ConsumerErrors, err = meter.Int64Counter("consumer.errors",
		metric.WithDescription("Total consumer processing errors"),
	); err != nil {
		return
	}
	return nil
}
