package dispatch

import (
	"context"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/jainprakhar845/tomato/internal/tracking"
	"github.com/jainprakhar845/tomato/internal/types"
)

const (
	// DefaultUnpaidExpiryInterval is the unpaid-expiry sweep interval from
	// PLAN §8.7.
	DefaultUnpaidExpiryInterval = 10 * time.Second
	// DefaultUnpaidExpiryBatchSize bounds how many overdue PLACED orders are
	// loaded per keyset page.
	DefaultUnpaidExpiryBatchSize = 500
)

// ExpiredUnpaidOrder is one overdue PLACED order discovered unlocked via
// orders_payment_sweep_idx.
type ExpiredUnpaidOrder struct {
	OrderID      string
	PaymentDueAt time.Time
}

// ExpireUnpaidOutcome captures the committed result of expiring one unpaid
// order.
type ExpireUnpaidOutcome struct {
	Expired   bool
	OrderID   string
	UpdatedAt time.Time
}

type unpaidExpiryStore interface {
	ListExpiredUnpaidOrdersBatch(ctx context.Context, afterDueAt *time.Time, afterID string, limit int) ([]ExpiredUnpaidOrder, error)
	ExpireUnpaidOrder(ctx context.Context, orderID string) (ExpireUnpaidOutcome, error)
}

// UnpaidExpiryStore owns the Postgres queries for the unpaid-expiry sweep.
type UnpaidExpiryStore struct {
	pool *pgxpool.Pool
}

// NewUnpaidExpiryStore returns an UnpaidExpiryStore backed by pool.
func NewUnpaidExpiryStore(pool *pgxpool.Pool) *UnpaidExpiryStore {
	return &UnpaidExpiryStore{pool: pool}
}

// ListExpiredUnpaidOrdersBatch returns up to limit PLACED orders whose
// payment_due_at has passed on the database clock, ordered by
// (payment_due_at, id).
func (s *UnpaidExpiryStore) ListExpiredUnpaidOrdersBatch(ctx context.Context, afterDueAt *time.Time, afterID string, limit int) ([]ExpiredUnpaidOrder, error) {
	if s == nil || s.pool == nil {
		return nil, errors.New("dispatch: unpaid expiry store pool is nil")
	}
	if limit <= 0 {
		limit = DefaultUnpaidExpiryBatchSize
	}

	var (
		rows pgx.Rows
		err  error
	)
	if afterDueAt == nil {
		rows, err = s.pool.Query(ctx, `
SELECT id, payment_due_at
FROM orders
WHERE status = 'PLACED'
  AND payment_due_at < now()
ORDER BY payment_due_at ASC, id ASC
LIMIT $1`, limit)
	} else {
		rows, err = s.pool.Query(ctx, `
SELECT id, payment_due_at
FROM orders
WHERE status = 'PLACED'
  AND payment_due_at < now()
  AND (payment_due_at, id) > ($1, $2)
ORDER BY payment_due_at ASC, id ASC
LIMIT $3`, *afterDueAt, afterID, limit)
	}
	if err != nil {
		return nil, fmt.Errorf("dispatch: list expired unpaid orders: %w", err)
	}
	defer rows.Close()

	var orders []ExpiredUnpaidOrder
	for rows.Next() {
		var o ExpiredUnpaidOrder
		if err := rows.Scan(&o.OrderID, &o.PaymentDueAt); err != nil {
			return nil, fmt.Errorf("dispatch: scan expired unpaid order: %w", err)
		}
		orders = append(orders, o)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("dispatch: iterate expired unpaid orders: %w", err)
	}
	return orders, nil
}

// ExpireUnpaidOrder conditionally cancels one overdue PLACED order with
// cancel_reason='PAYMENT_TIMEOUT'. No outbox rows are written because the
// restaurant was never engaged and no payment was confirmed (PLAN §4.2, §8.7).
//
// OUT-OF-BRIEF: A3 (unpaid-expiry cancellation; see docs/ambiguous-not-focused.md).
// AMBIGUITY: A10 (uses CANCELLED with PAYMENT_TIMEOUT instead of a new status).
func (s *UnpaidExpiryStore) ExpireUnpaidOrder(ctx context.Context, orderID string) (ExpireUnpaidOutcome, error) {
	if s == nil || s.pool == nil {
		return ExpireUnpaidOutcome{}, errors.New("dispatch: unpaid expiry store pool is nil")
	}

	var outcome ExpireUnpaidOutcome
	err := s.pool.QueryRow(ctx, `
UPDATE orders
SET status = 'CANCELLED',
    cancel_reason = 'PAYMENT_TIMEOUT',
    cancelled_at = now(),
    updated_at = now()
WHERE id = $1
  AND status = 'PLACED'
  AND payment_due_at < now()
RETURNING id, updated_at`, orderID).Scan(&outcome.OrderID, &outcome.UpdatedAt)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return ExpireUnpaidOutcome{}, nil
		}
		return ExpireUnpaidOutcome{}, fmt.Errorf("dispatch: expire unpaid order %s: %w", orderID, err)
	}
	outcome.Expired = true
	return outcome, nil
}

// UnpaidExpirySweeper cancels PLACED orders past payment_due_at with
// cancel_reason='PAYMENT_TIMEOUT' and publishes status events after commit
// (PLAN §4.1, §4.2, §8.7, §10).
//
// OUT-OF-BRIEF: A3 (unpaid-expiry sweep; see docs/ambiguous-not-focused.md).
// AMBIGUITY: A10 (uses CANCELLED with PAYMENT_TIMEOUT instead of a new status).
type UnpaidExpirySweeper struct {
	store     unpaidExpiryStore
	publisher tracking.Publisher
	interval  time.Duration
	batchSize int
}

// NewUnpaidExpirySweeper creates an UnpaidExpirySweeper backed by pool.
func NewUnpaidExpirySweeper(pool *pgxpool.Pool) *UnpaidExpirySweeper {
	var store unpaidExpiryStore
	if pool != nil {
		store = NewUnpaidExpiryStore(pool)
	}
	return newUnpaidExpirySweeperWithDeps(store)
}

func newUnpaidExpirySweeperWithDeps(store unpaidExpiryStore) *UnpaidExpirySweeper {
	return &UnpaidExpirySweeper{
		store:     store,
		interval:  DefaultUnpaidExpiryInterval,
		batchSize: DefaultUnpaidExpiryBatchSize,
	}
}

// WithInterval configures the sweep interval. Non-positive values are ignored.
func (s *UnpaidExpirySweeper) WithInterval(d time.Duration) *UnpaidExpirySweeper {
	if d > 0 {
		s.interval = d
	}
	return s
}

// WithBatchSize configures how many overdue orders are fetched per keyset page.
// Non-positive values are ignored.
func (s *UnpaidExpirySweeper) WithBatchSize(n int) *UnpaidExpirySweeper {
	if n > 0 {
		s.batchSize = n
	}
	return s
}

// WithPublisher configures the post-commit tracking event publisher.
func (s *UnpaidExpirySweeper) WithPublisher(p tracking.Publisher) *UnpaidExpirySweeper {
	s.publisher = p
	return s
}

// SweepOnce scans overdue PLACED orders in keyset-paginated batches, cancels
// each conditionally with PAYMENT_TIMEOUT, and publishes a status event after
// commit. It returns how many orders were cancelled.
func (s *UnpaidExpirySweeper) SweepOnce(ctx context.Context) (int, error) {
	if s == nil || s.store == nil {
		return 0, errors.New("dispatch: unpaid expiry sweeper dependencies are not configured")
	}
	batchSize := s.batchSize
	if batchSize <= 0 {
		batchSize = DefaultUnpaidExpiryBatchSize
	}

	var (
		cancelled  int
		errs       []error
		afterDueAt *time.Time
		afterID    string
	)
	for {
		batch, err := s.store.ListExpiredUnpaidOrdersBatch(ctx, afterDueAt, afterID, batchSize)
		if err != nil {
			errs = append(errs, err)
			return cancelled, errors.Join(errs...)
		}
		if len(batch) == 0 {
			break
		}

		for _, c := range batch {
			// Advance the keyset cursor before processing so a failing row
			// cannot stall the current pass; the next sweep retries it.
			ts := c.PaymentDueAt
			afterDueAt = &ts
			afterID = c.OrderID

			outcome, err := s.store.ExpireUnpaidOrder(ctx, c.OrderID)
			if err != nil {
				errs = append(errs, err)
				continue
			}
			if !outcome.Expired {
				continue
			}
			cancelled++
			if err := s.publishCancelled(ctx, outcome); err != nil {
				errs = append(errs, err)
			}
		}

		if len(batch) < batchSize {
			break
		}
	}
	return cancelled, errors.Join(errs...)
}

func (s *UnpaidExpirySweeper) publishCancelled(ctx context.Context, outcome ExpireUnpaidOutcome) error {
	if s.publisher == nil {
		return nil
	}
	reason := string(types.CancelPaymentTimeout)
	ev, err := tracking.NewStatusEvent(tracking.StatusPayload{
		OrderID:      outcome.OrderID,
		Status:       string(types.StatusCancelled),
		CancelReason: &reason,
		At:           outcome.UpdatedAt.UTC(),
	})
	if err != nil {
		return fmt.Errorf("dispatch: build status event for unpaid-expired order %s: %w", outcome.OrderID, err)
	}
	pubCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), reenqueueTimeout)
	defer cancel()
	if err := s.publisher.PublishEvent(pubCtx, outcome.OrderID, ev); err != nil {
		return fmt.Errorf("dispatch: publish status event for unpaid-expired order %s: %w", outcome.OrderID, err)
	}
	return nil
}

// Run executes SweepOnce on the configured interval until ctx is cancelled.
func (s *UnpaidExpirySweeper) Run(ctx context.Context) {
	interval := s.interval
	if interval <= 0 {
		interval = DefaultUnpaidExpiryInterval
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if _, err := s.SweepOnce(ctx); err != nil && ctx.Err() == nil {
				log.Printf("dispatch: unpaid expiry sweep: %v", err)
			}
		}
	}
}
