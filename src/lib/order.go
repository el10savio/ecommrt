package lib

import (
	"encoding/csv"
	"fmt"
	"io"
	"os"
)

type OrderEvent struct {
	OrderID                string `json:"order_id"`
	CustomerID             string `json:"customer_id"`
	OrderPurchaseTimestamp string `json:"order_purchase_timestamp"`
}

// LoadOrders reads the Olist orders CSV and returns all rows as OrderEvent slice.
// Column positions in the CSV:
//
//	0: order_id
//	1: customer_id
//	2: order_status                    (skipped)
//	3: order_purchase_timestamp
//	4: order_approved_at               (skipped)
//	5: order_delivered_carrier_date    (skipped)
//	6: order_delivered_customer_date   (skipped)
//	7: order_estimated_delivery_date   (skipped)
func LoadOrders(path string) ([]OrderEvent, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open %s: %w", path, err)
	}
	defer f.Close()

	r := csv.NewReader(f)
	r.FieldsPerRecord = -1 // allow variable-length rows; short ones are skipped below
	if _, err := r.Read(); err != nil {
		return nil, fmt.Errorf("read header: %w", err)
	}

	var events []OrderEvent
	for {
		row, err := r.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("read row: %w", err)
		}
		if len(row) < 4 {
			continue
		}
		events = append(events, OrderEvent{
			OrderID:                row[0],
			CustomerID:             row[1],
			OrderPurchaseTimestamp: row[3],
		})
	}
	return events, nil
}
