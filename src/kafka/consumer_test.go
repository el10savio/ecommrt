package kafka

import (
	"context"
	"testing"

	"github.com/el10savio/ecommrt/src/lib"
	kafkago "github.com/segmentio/kafka-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

type mockBatchInserter struct {
	rowsAffected int64
	err          error
	received     []lib.OrderEvent
}

func (m *mockBatchInserter) InsertBatch(_ context.Context, events []OrderEvent) (int64, error) {
	m.received = append(m.received, events...)
	return m.rowsAffected, m.err
}

func newTestConsumer() *Consumer {
	return &Consumer{logger: zap.NewNop()}
}

func TestParseMessage(t *testing.T) {
	tests := []struct {
		name    string
		payload string
		wantOK  bool
		wantID  string
		wantCID string
	}{
		{
			name:    "valid JSON parses correctly",
			payload: `{"order_id":"abc","customer_id":"cust1","order_purchase_timestamp":"2017-10-02 10:56:33"}`,
			wantOK:  true,
			wantID:  "abc",
			wantCID: "cust1",
		},
		{
			name:    "valid JSON with empty timestamp",
			payload: `{"order_id":"xyz","customer_id":"c2","order_purchase_timestamp":""}`,
			wantOK:  true,
			wantID:  "xyz",
		},
		{
			name:    "invalid JSON returns false",
			payload: `not json`,
			wantOK:  false,
		},
		{
			name:    "empty payload returns false",
			payload: ``,
			wantOK:  false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := newTestConsumer()
			msg := kafkago.Message{Value: []byte(tt.payload)}

			event, ok := c.parseMessage(msg)

			require.Equal(t, tt.wantOK, ok)
			if tt.wantOK {
				assert.Equal(t, tt.wantID, event.OrderID)
				if tt.wantCID != "" {
					assert.Equal(t, tt.wantCID, event.CustomerID)
				}
			}
		})
	}
}
