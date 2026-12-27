package dispatch

import (
	"context"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	// DefaultReconcilerInterval is the default interval for scanning due READY
	// orders in Postgres (PLAN §8.2: "every few seconds").
	DefaultReconcilerInterval = 3 * time.Second
	// DefaultReconcilerReenqueueCooldown bounds how long an already-enqueued
	// due READY order waits before the reconciler re-enqueues it again to
	// self-heal from lost stream messages or Redis data loss.
	DefaultReconcilerReenqueueCooldown = 30 * time.Second
	// DefaultReconcilerBatchSize bounds how many due orders one reconciler pass
	// reads and enqueues.
	DefaultReconcilerBatchSize = 500
)

// DueDispatchOrder is one READY, unassigned order with no active offer whose
// dispatch job is due to be enqueued.
type DueDispatchOrder struct {
	OrderID string
	CityID  string
}

type reconcilerStore interface {
	ListDueOrders(ctx context.Context, cooldown time.Duration, limit int) ([]DueDispatchOrder, time.Time, error)
	MarkEnqueued(ctx context.Context, orderID string, listedAt time.Time) error
}

// ReconcilerStore owns the Postgres queries for the dispatch reconciler.
type ReconcilerStore struct {
	pool *pgxpool.Pool
}

// NewReconcilerStore returns a ReconcilerStore backed by pool.
func NewReconcilerStore(pool *pgxpool.Pool) *ReconcilerStore {
	return &ReconcilerStore{pool: pool}
}

// ListDueOrders returns up to limit READY orders with no active assignment and
// no active offer that are due for enqueue, along with the database clock
// timestamp (listedAt) used for the subsequent MarkEnqueued update.
//
// An order is due when:
//   - it has no dispatch_state row yet (e.g. direct-SQL READY order), or
//   - next_attempt_at <= now() AND one of:
//   - last_enqueued_at IS NULL (never enqueued by reconciler, or reset by
//     offer expiry / lease revocation),
//   - last_enqueued_at < next_attempt_at (DeferOrder pushed backoff forward
//     after the previous enqueue and that deadline has now arrived), or
//   - last_enqueued_at <= now() - cooldown (self-heal if the stream job was
//     lost after the previous enqueue).
func (s *ReconcilerStore) ListDueOrders(ctx context.Context, cooldown time.Duration, limit int) ([]DueDispatchOrder, time.Time, error) {
	if s == nil || s.pool == nil {
		return nil, time.Time{}, errors.New("dispatch: reconciler store pool is nil")
	}
	if cooldown <= 0 {
		cooldown = DefaultReconcilerReenqueueCooldown
	}
	if limit <= 0 {
		limit = DefaultReconcilerBatchSize
	}

	rows, err := s.pool.Query(ctx, `
WITH clock AS (SELECT now() AS ts)
SELECT o.id, o.city_id, clock.ts
FROM orders o
CROSS JOIN clock
LEFT JOIN dispatch_state ds ON ds.order_id = o.id
WHERE o.status = 'READY'
  AND o.active_assignment_id IS NULL
  AND NOT EXISTS (SELECT 1 FROM offers f WHERE f.order_id = o.id AND f.status = 'OFFERED')
  AND NOT EXISTS (SELECT 1 FROM assignments a WHERE a.order_id = o.id AND a.status = 'ACTIVE')
  AND (
    ds.order_id IS NULL
    OR (
      ds.next_attempt_at <= clock.ts
      AND (
        ds.last_enqueued_at IS NULL
        OR ds.last_enqueued_at < ds.next_attempt_at
        OR ds.last_enqueued_at <= clock.ts - make_interval(secs => $1)
      )
    )
  )
ORDER BY COALESCE(ds.last_enqueued_at, '-infinity'::timestamptz) ASC,
         COALESCE(ds.next_attempt_at, o.ready_at, o.created_at) ASC,
         o.id ASC
LIMIT $2`, cooldown.Seconds(), limit)
	if err != nil {
		return nil, time.Time{}, fmt.Errorf("dispatch: list due orders: %w", err)
	}
	defer rows.Close()

	var (
		orders   []DueDispatchOrder
		listedAt time.Time
	)
	for rows.Next() {
		var (
			o  DueDispatchOrder
			ts time.Time
		)
		if err := rows.Scan(&o.OrderID, &o.CityID, &ts); err != nil {
			return nil, time.Time{}, fmt.Errorf("dispatch: scan due order: %w", err)
		}
		listedAt = ts
		orders = append(orders, o)
	}
	if err := rows.Err(); err != nil {
		return nil, time.Time{}, fmt.Errorf("dispatch: iterate due orders: %w", err)
	}
	return orders, listedAt, nil
}

// MarkEnqueued records listedAt (the DB timestamp captured before XADD) as
// dispatch_state.last_enqueued_at without moving it backward. Using listedAt
// rather than now() ensures a DeferOrder, OfferExpiry, or LeaseExpiry that
// commits while XADD is in flight stays accurately due on later ticks.
func (s *ReconcilerStore) MarkEnqueued(ctx context.Context, orderID string, listedAt time.Time) error {
	if s == nil || s.pool == nil {
		return errors.New("dispatch: reconciler store pool is nil")
	}
	if _, err := s.pool.Exec(ctx, `
INSERT INTO dispatch_state (order_id, attempt, last_enqueued_at, next_attempt_at)
VALUES ($1, 0, $2, $2)
ON CONFLICT (order_id) DO UPDATE
  SET last_enqueued_at = GREATEST(COALESCE(dispatch_state.last_enqueued_at, '-infinity'::timestamptz), $2)`,
		orderID, listedAt); err != nil {
		return fmt.Errorf("dispatch: mark order %s enqueued: %w", orderID, err)
	}
	return nil
}

// Reconciler is the durability backstop for dispatch:ready (PLAN §8.2, T26).
// It periodically scans Postgres for due, unassigned READY orders with no
// active offer, enqueues them to Redis, and records dispatch_state.last_enqueued_at
// so a lost XADD, crashed worker, or Redis flush self-heals without spamming
// duplicate jobs on every tick.
type Reconciler struct {
	store             reconcilerStore
	enqueuer          DispatchEnqueuer
	interval          time.Duration
	reenqueueCooldown time.Duration
	batchSize         int
}

// NewReconciler creates a Reconciler backed by pool and enqueuer.
func NewReconciler(pool *pgxpool.Pool, enqueuer DispatchEnqueuer) *Reconciler {
	var store reconcilerStore
	if pool != nil {
		store = NewReconcilerStore(pool)
	}
	return newReconcilerWithDeps(store, enqueuer)
}

func newReconcilerWithDeps(store reconcilerStore, enqueuer DispatchEnqueuer) *Reconciler {
	return &Reconciler{
		store:             store,
		enqueuer:          enqueuer,
		interval:          DefaultReconcilerInterval,
		reenqueueCooldown: DefaultReconcilerReenqueueCooldown,
		batchSize:         DefaultReconcilerBatchSize,
	}
}

// WithInterval configures the scan interval. Non-positive values are ignored.
func (r *Reconciler) WithInterval(d time.Duration) *Reconciler {
	if d > 0 {
		r.interval = d
	}
	return r
}

// WithReenqueueCooldown configures how long an already-enqueued due order
// waits before being re-enqueued again when still unassigned and undeferred.
// Non-positive values are ignored.
func (r *Reconciler) WithReenqueueCooldown(d time.Duration) *Reconciler {
	if d > 0 {
		r.reenqueueCooldown = d
	}
	return r
}

// WithBatchSize configures the maximum due orders processed per pass.
// Non-positive values are ignored.
func (r *Reconciler) WithBatchSize(n int) *Reconciler {
	if n > 0 {
		r.batchSize = n
	}
	return r
}

// SweepOnce scans for due READY orders, calls EnqueueReady without holding any
// Postgres lock, and records last_enqueued_at only after XADD succeeds so a
// Redis failure retries on the very next tick. It returns the number of orders
// enqueued.
func (r *Reconciler) SweepOnce(ctx context.Context) (int, error) {
	if r == nil || r.store == nil || r.enqueuer == nil {
		return 0, errors.New("dispatch: reconciler dependencies are not configured")
	}
	cooldown := r.reenqueueCooldown
	if cooldown <= 0 {
		cooldown = DefaultReconcilerReenqueueCooldown
	}
	batchSize := r.batchSize
	if batchSize <= 0 {
		batchSize = DefaultReconcilerBatchSize
	}

	due, listedAt, err := r.store.ListDueOrders(ctx, cooldown, batchSize)
	if err != nil {
		return 0, err
	}
	if len(due) == 0 {
		return 0, nil
	}

	var (
		enqueued int
		errs     []error
	)
	for _, o := range due {
		if ctx.Err() != nil {
			errs = append(errs, ctx.Err())
			break
		}
		enqCtx, cancel := context.WithTimeout(ctx, reenqueueTimeout)
		err := r.enqueuer.EnqueueReady(enqCtx, o.OrderID, o.CityID)
		cancel()
		if err != nil {
			errs = append(errs, fmt.Errorf("dispatch: reconciler enqueue order %s: %w", o.OrderID, err))
			continue
		}
		enqueued++
		if err := r.store.MarkEnqueued(ctx, o.OrderID, listedAt); err != nil {
			errs = append(errs, err)
		}
	}
	return enqueued, errors.Join(errs...)
}

// Run executes SweepOnce on the configured interval until ctx is cancelled.
func (r *Reconciler) Run(ctx context.Context) {
	interval := r.interval
	if interval <= 0 {
		interval = DefaultReconcilerInterval
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if _, err := r.SweepOnce(ctx); err != nil && ctx.Err() == nil {
				log.Printf("dispatch: reconciler sweep: %v", err)
			}
		}
	}
}
