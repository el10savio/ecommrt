package lib_test

import (
	"os"
	"testing"

	"github.com/el10savio/ecommrt/src/lib"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const csvHeader = "order_id,customer_id,order_status,order_purchase_timestamp,order_approved_at,order_delivered_carrier_date,order_delivered_customer_date,order_estimated_delivery_date\n"

func writeTempCSV(t *testing.T, content string) string {
	t.Helper()
	f, err := os.CreateTemp("", "orders_*.csv")
	require.NoError(t, err, "create temp file")
	f.WriteString(content)
	f.Close()
	t.Cleanup(func() { os.Remove(f.Name()) })
	return f.Name()
}

func TestLoadOrders(t *testing.T) {
	tests := []struct {
		name       string
		rows       string
		wantCount  int
		wantEvents []lib.OrderEvent
	}{
		{
			name: "parses fields correctly",
			rows: "order1,cust1,delivered,2017-10-02 10:56:33,,,2017-10-10 00:00:00,2017-10-18 00:00:00\n",
			wantCount: 1,
			wantEvents: []lib.OrderEvent{
				{OrderID: "order1", CustomerID: "cust1", OrderPurchaseTimestamp: "2017-10-02 10:56:33"},
			},
		},
		{
			name: "parses multiple rows",
			rows: "o1,c1,delivered,2017-01-01 00:00:00,,,2017-01-10 00:00:00,2017-01-15 00:00:00\n" +
				"o2,c2,shipped,2018-06-15 12:30:00,,,2018-06-25 00:00:00,2018-07-01 00:00:00\n",
			wantCount: 2,
		},
		{
			name: "skips rows with fewer than 4 fields",
			rows: "o1,c1,delivered\n" +
				"o2,c2,shipped,2018-06-15 12:30:00,,,2018-06-25 00:00:00,2018-07-01 00:00:00\n",
			wantCount: 1,
			wantEvents: []lib.OrderEvent{
				{OrderID: "o2", CustomerID: "c2", OrderPurchaseTimestamp: "2018-06-15 12:30:00"},
			},
		},
		{
			name:      "preserves empty purchase timestamp",
			rows:      "o1,c1,invoiced,,,,,\n",
			wantCount: 1,
			wantEvents: []lib.OrderEvent{
				{OrderID: "o1", CustomerID: "c1", OrderPurchaseTimestamp: ""},
			},
		},
		{
			name:      "returns empty slice for header-only file",
			rows:      "",
			wantCount: 0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			path := writeTempCSV(t, csvHeader+tt.rows)

			events, err := lib.LoadOrders(path)
			require.NoError(t, err)
			assert.Len(t, events, tt.wantCount)

			for i, want := range tt.wantEvents {
				assert.Equal(t, want.OrderID, events[i].OrderID, "OrderID[%d]", i)
				assert.Equal(t, want.CustomerID, events[i].CustomerID, "CustomerID[%d]", i)
				assert.Equal(t, want.OrderPurchaseTimestamp, events[i].OrderPurchaseTimestamp, "OrderPurchaseTimestamp[%d]", i)
			}
		})
	}
}

func TestLoadOrders_FileNotFound(t *testing.T) {
	_, err := lib.LoadOrders("/nonexistent/path.csv")
	assert.Error(t, err)
}
