package kafka

import (
	"context"

	"github.com/el10savio/ecommrt/src/lib"
)

const TopicIngest = "orders.ingest"

type OrderEvent = lib.OrderEvent

type EventPublisher interface {
	Publish(ctx context.Context, event OrderEvent) error
}
