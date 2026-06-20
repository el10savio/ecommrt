package postgres

import (
	"context"
	"fmt"
	"time"

	"github.com/el10savio/ecommrt/src/lib"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.uber.org/zap"
)

func Connect(ctx context.Context, dsn string) (*pgxpool.Pool, error) {
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, fmt.Errorf("pgxpool.New: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		return nil, fmt.Errorf("postgres ping: %w", err)
	}
	return pool, nil
}

// WaitForTable retries until the orders table is accessible, protecting against
// the consumer starting before make schema has run.
func WaitForTable(ctx context.Context, pool *pgxpool.Pool, log *zap.Logger) error {
	for {
		_, err := pool.Exec(ctx, "SELECT 1 FROM orders LIMIT 1")
		if err == nil {
			return nil
		}
		log.Warn("orders table not ready, retrying in 3s", zap.Error(err))
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(3 * time.Second):
		}
	}
}

// Store wraps pgxpool.Pool and implements kafka.BatchInserter.
type Store struct {
	pool *pgxpool.Pool
}

func NewStore(pool *pgxpool.Pool) *Store { return &Store{pool: pool} }

// InsertBatch inserts up to len(events) rows in a single statement, amortising
// the WAL flush cost across the whole batch. ON CONFLICT DO NOTHING makes it
// safe to replay: duplicate rows are silently skipped.
func (s *Store) InsertBatch(ctx context.Context, events []lib.OrderEvent) (int64, error) {
	if len(events) == 0 {
		return 0, nil
	}
	orderIDs := make([]string, len(events))
	customerIDs := make([]string, len(events))
	timestamps := make([]*time.Time, len(events))
	for i, e := range events {
		orderIDs[i] = e.OrderID
		customerIDs[i] = e.CustomerID
		timestamps[i] = parseTimestamp(e.OrderPurchaseTimestamp)
	}
	tag, err := s.pool.Exec(ctx, `
		INSERT INTO orders (order_id, customer_id, order_purchase_timestamp)
		SELECT unnest($1::text[]), unnest($2::text[]), unnest($3::timestamp[])
		ON CONFLICT (order_id) DO NOTHING
	`, orderIDs, customerIDs, timestamps)
	if err != nil {
		return 0, err
	}
	return tag.RowsAffected(), nil
}

func parseTimestamp(s string) *time.Time {
	if s == "" {
		return nil
	}
	t, err := time.Parse("2006-01-02 15:04:05", s)
	if err != nil {
		return nil
	}
	return &t
}
