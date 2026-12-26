// Package dispatch hosts the background worker loops and sweeps. T11 adds the
// outbox delivery sweep (PLAN §8.7); T13 adds the dispatch stream consumer.
package dispatch

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/jainprakhar845/tomato/internal/platform/postgres"
)

const (
	// DefaultOutboxInterval is the outbox sweep interval from PLAN §8.7.
	DefaultOutboxInterval = 5 * time.Second
	// DefaultOutboxBatchSize bounds how many rows one sweep transaction claims.
	DefaultOutboxBatchSize = 100
)

// OutboxMessage represents one row of notifications_outbox.
//
// OUT-OF-BRIEF: A1 (no-op outbox delivery; see docs/ambiguous-not-focused.md).
type OutboxMessage struct {
	ID            int64
	RecipientType string
	RecipientID   string
	Type          string
	Payload       json.RawMessage
}

// OutboxSender delivers outbox notifications. Production builds would plug in
// push/refund adapters; here the default is NoopSender.
type OutboxSender interface {
	Send(ctx context.Context, msg OutboxMessage) error
}

// NoopSender marks notifications delivered without contacting external systems.
//
// OUT-OF-BRIEF: A1 (no push infrastructure in the brief; see docs/ambiguous-not-focused.md).
type NoopSender struct{}

// Send does nothing and succeeds.
func (NoopSender) Send(_ context.Context, _ OutboxMessage) error {
	return nil
}

// OutboxSweeper periodically marks unsent notifications_outbox rows sent.
// It uses FOR UPDATE SKIP LOCKED so concurrent workers never double-deliver
// the same row.
type OutboxSweeper struct {
	pool      *pgxpool.Pool
	sender    OutboxSender
	interval  time.Duration
	batchSize int
}

// NewOutboxSweeper creates an OutboxSweeper backed by pool. A nil sender uses
// NoopSender.
func NewOutboxSweeper(pool *pgxpool.Pool, sender OutboxSender) *OutboxSweeper {
	if sender == nil {
		sender = NoopSender{}
	}
	return &OutboxSweeper{
		pool:      pool,
		sender:    sender,
		interval:  DefaultOutboxInterval,
		batchSize: DefaultOutboxBatchSize,
	}
}

// WithInterval configures the sweep interval. Non-positive values are ignored.
func (s *OutboxSweeper) WithInterval(d time.Duration) *OutboxSweeper {
	if d > 0 {
		s.interval = d
	}
	return s
}

// WithBatchSize configures the maximum rows processed per sweep. Non-positive
// values are ignored.
func (s *OutboxSweeper) WithBatchSize(n int) *OutboxSweeper {
	if n > 0 {
		s.batchSize = n
	}
	return s
}

// SweepOnce claims up to batchSize unsent rows, invokes the sender, and sets
// sent_at = now() inside one transaction. Returns the number of rows marked
// sent.
//
// OUT-OF-BRIEF: A1 (no-op sender runs in-tx with SKIP LOCKED; a real external
// sender would separate claim and send).
func (s *OutboxSweeper) SweepOnce(ctx context.Context) (int, error) {
	if s == nil || s.pool == nil {
		return 0, errors.New("dispatch: outbox sweeper pool is nil")
	}

	var delivered int
	err := postgres.RunInTx(ctx, s.pool, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `
SELECT id, recipient_type, recipient_id, type, payload
FROM notifications_outbox
WHERE sent_at IS NULL
ORDER BY id
LIMIT $1
FOR UPDATE SKIP LOCKED`, s.batchSize)
		if err != nil {
			return fmt.Errorf("dispatch: select unsent outbox rows: %w", err)
		}
		defer rows.Close()

		var msgs []OutboxMessage
		for rows.Next() {
			var msg OutboxMessage
			if err := rows.Scan(&msg.ID, &msg.RecipientType, &msg.RecipientID, &msg.Type, &msg.Payload); err != nil {
				return fmt.Errorf("dispatch: scan outbox row: %w", err)
			}
			msgs = append(msgs, msg)
		}
		if err := rows.Err(); err != nil {
			return fmt.Errorf("dispatch: iterate outbox rows: %w", err)
		}
		if len(msgs) == 0 {
			return nil
		}

		ids := make([]int64, 0, len(msgs))
		for _, msg := range msgs {
			if err := s.sender.Send(ctx, msg); err != nil {
				return fmt.Errorf("dispatch: send outbox row %d: %w", msg.ID, err)
			}
			ids = append(ids, msg.ID)
		}

		if _, err := tx.Exec(ctx, `
UPDATE notifications_outbox
SET sent_at = now()
WHERE id = ANY($1)`, ids); err != nil {
			return fmt.Errorf("dispatch: mark outbox rows sent: %w", err)
		}

		delivered = len(ids)
		return nil
	})
	if err != nil {
		return 0, err
	}
	return delivered, nil
}

// Run executes SweepOnce on the configured interval until ctx is cancelled.
func (s *OutboxSweeper) Run(ctx context.Context) {
	interval := s.interval
	if interval <= 0 {
		interval = DefaultOutboxInterval
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if _, err := s.SweepOnce(ctx); err != nil && ctx.Err() == nil {
				log.Printf("dispatch: outbox sweep: %v", err)
			}
		}
	}
}
