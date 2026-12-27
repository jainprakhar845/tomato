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

	"github.com/jainprakhar845/tomato/internal/platform/clock"
	"github.com/jainprakhar845/tomato/internal/platform/postgres"
	"github.com/jainprakhar845/tomato/internal/tracking"
	"github.com/jainprakhar845/tomato/internal/types"
)

const (
	// DefaultLeaseSweepInterval is the assignment-lease sweep interval from
	// PLAN §8.7.
	DefaultLeaseSweepInterval = 5 * time.Second
	// DefaultLeaseTimeout is ASSIGNMENT_LEASE_SECONDS from PLAN §4.4 and §14.
	DefaultLeaseTimeout = 240 * time.Second
	// DefaultLeaseSweepBatchSize bounds how many ACTIVE assignments on READY
	// orders are loaded per keyset page.
	DefaultLeaseSweepBatchSize = 500
)

// ReadyActiveAssignment is one ACTIVE assignment linked to a READY order read
// unlocked before checking pos:{rider_id} in Redis.
type ReadyActiveAssignment struct {
	AssignmentID   string
	OrderID        string
	RiderID        string
	DBLeaseExpired bool
}

// RevokeAssignmentOutcome captures the committed result of revoking one
// expired assignment.
type RevokeAssignmentOutcome struct {
	Revoked      bool
	AssignmentID string
	OrderID      string
	CityID       string
	RiderID      string
	FencingToken int64
	RevokedAt    time.Time
	Reenqueue    bool
}

type leaseStore interface {
	ListReadyActiveAssignmentsBatch(ctx context.Context, afterID string, limit int) ([]ReadyActiveAssignment, error)
	RevokeExpiredAssignment(ctx context.Context, assignmentID, orderID string, requireDBLeaseExpired bool) (RevokeAssignmentOutcome, error)
}

type leaseTracking interface {
	GetRiderPos(ctx context.Context, riderID string) (tracking.RiderPos, bool, error)
	RemoveRiderOrder(ctx context.Context, riderID, orderID string) error
}

// LeaseStore owns the Postgres queries for the assignment-lease sweep.
type LeaseStore struct {
	pool *pgxpool.Pool
}

// NewLeaseStore returns a LeaseStore backed by pool.
func NewLeaseStore(pool *pgxpool.Pool) *LeaseStore {
	return &LeaseStore{pool: pool}
}

// ListReadyActiveAssignmentsBatch returns up to limit ACTIVE assignments on
// READY orders using keyset pagination ordered by assignment id. PICKED_UP
// orders are intentionally excluded because there is no lease after pickup
// (PLAN §4.4, A5).
func (s *LeaseStore) ListReadyActiveAssignmentsBatch(ctx context.Context, afterID string, limit int) ([]ReadyActiveAssignment, error) {
	if s == nil || s.pool == nil {
		return nil, errors.New("dispatch: lease store pool is nil")
	}
	if limit <= 0 {
		limit = DefaultLeaseSweepBatchSize
	}

	var (
		rows pgx.Rows
		err  error
	)
	if afterID == "" {
		rows, err = s.pool.Query(ctx, `
SELECT a.id, a.order_id, a.rider_id, (a.lease_expires_at < now())
FROM assignments a
JOIN orders o
  ON o.id = a.order_id
 AND o.active_assignment_id = a.id
WHERE a.status = 'ACTIVE'
  AND o.status = 'READY'
ORDER BY a.id ASC
LIMIT $1`, limit)
	} else {
		rows, err = s.pool.Query(ctx, `
SELECT a.id, a.order_id, a.rider_id, (a.lease_expires_at < now())
FROM assignments a
JOIN orders o
  ON o.id = a.order_id
 AND o.active_assignment_id = a.id
WHERE a.status = 'ACTIVE'
  AND o.status = 'READY'
  AND a.id > $1
ORDER BY a.id ASC
LIMIT $2`, afterID, limit)
	}
	if err != nil {
		return nil, fmt.Errorf("dispatch: list ready active assignments: %w", err)
	}
	defer rows.Close()

	var assignments []ReadyActiveAssignment
	for rows.Next() {
		var a ReadyActiveAssignment
		if err := rows.Scan(&a.AssignmentID, &a.OrderID, &a.RiderID, &a.DBLeaseExpired); err != nil {
			return nil, fmt.Errorf("dispatch: scan ready active assignment: %w", err)
		}
		assignments = append(assignments, a)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("dispatch: iterate ready active assignments: %w", err)
	}
	return assignments, nil
}

// RevokeExpiredAssignment revokes one ACTIVE assignment on a READY order inside
// a single transaction following the global lock order (order -> assignment;
// PLAN §8.1). When requireDBLeaseExpired is true (the pos: fallback path), the
// transaction re-checks assignments.lease_expires_at < now() on the database
// clock before revoking.
//
// In the same transaction it clears orders.active_assignment_id, writes a
// RIDER_ORDER_REVOKED outbox row, and durably upserts dispatch_state
// (attempt=0, last_enqueued_at=NULL, next_attempt_at=now()) when no active
// offer exists so a post-commit Redis failure or crash cannot strand the order.
//
// OUT-OF-BRIEF: A4 (lease revocation and RIDER_ORDER_REVOKED outbox row; see
// docs/ambiguous-not-focused.md).
func (s *LeaseStore) RevokeExpiredAssignment(ctx context.Context, assignmentID, orderID string, requireDBLeaseExpired bool) (RevokeAssignmentOutcome, error) {
	if s == nil || s.pool == nil {
		return RevokeAssignmentOutcome{}, errors.New("dispatch: lease store pool is nil")
	}

	var outcome RevokeAssignmentOutcome
	err := postgres.RunInTx(ctx, s.pool, func(tx pgx.Tx) error {
		// 1. Lock the order row first (global lock order: order -> offer -> rider -> assignment).
		var (
			orderCityID        string
			orderStatus        string
			activeAssignmentID *string
		)
		if err := tx.QueryRow(ctx, `
SELECT city_id, status, active_assignment_id
FROM orders
WHERE id = $1
FOR UPDATE`, orderID).Scan(&orderCityID, &orderStatus, &activeAssignmentID); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return nil
			}
			return fmt.Errorf("dispatch: lock order %s for lease revocation: %w", orderID, err)
		}
		if orderStatus != string(types.StatusReady) || activeAssignmentID == nil || *activeAssignmentID != assignmentID {
			return nil
		}

		// 2. Lock and verify the assignment row.
		var (
			riderID        string
			assignStatus   string
			fencingToken   int64
			dbLeaseExpired bool
		)
		if err := tx.QueryRow(ctx, `
SELECT rider_id, status, fencing_token, (lease_expires_at < now())
FROM assignments
WHERE id = $1 AND order_id = $2
FOR UPDATE`, assignmentID, orderID).Scan(&riderID, &assignStatus, &fencingToken, &dbLeaseExpired); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return nil
			}
			return fmt.Errorf("dispatch: lock assignment %s for lease revocation: %w", assignmentID, err)
		}
		if assignStatus != string(types.AssignmentActive) {
			return nil
		}
		if requireDBLeaseExpired && !dbLeaseExpired {
			return nil
		}

		// 3. Conditionally revoke the assignment.
		assignTag, err := tx.Exec(ctx, `
UPDATE assignments
SET status = 'REVOKED', ended_at = now()
WHERE id = $1 AND order_id = $2 AND status = 'ACTIVE'`, assignmentID, orderID)
		if err != nil {
			return fmt.Errorf("dispatch: revoke assignment %s: %w", assignmentID, err)
		}
		if assignTag.RowsAffected() != 1 {
			return nil
		}

		// 4. Conditionally clear orders.active_assignment_id so the old rider's
		// late PICKED_UP fails the ownership fence.
		var revokedAt time.Time
		if err := tx.QueryRow(ctx, `
UPDATE orders
SET active_assignment_id = NULL, updated_at = now()
WHERE id = $1 AND status = 'READY' AND active_assignment_id = $2
RETURNING updated_at`, orderID, assignmentID).Scan(&revokedAt); err != nil {
			return fmt.Errorf("dispatch: clear active assignment %s on order %s: %w", assignmentID, orderID, err)
		}

		// 5. Write RIDER_ORDER_REVOKED outbox notification.
		// OUT-OF-BRIEF: A4 (no push infrastructure; see docs/ambiguous-not-focused.md).
		payload, err := json.Marshal(struct {
			OrderID      string `json:"order_id"`
			AssignmentID string `json:"assignment_id"`
			FencingToken int64  `json:"fencing_token"`
			Reason       string `json:"reason"`
		}{
			OrderID:      orderID,
			AssignmentID: assignmentID,
			FencingToken: fencingToken,
			Reason:       "LEASE_EXPIRED",
		})
		if err != nil {
			return fmt.Errorf("dispatch: marshal RIDER_ORDER_REVOKED payload: %w", err)
		}
		if _, err := tx.Exec(ctx, `
INSERT INTO notifications_outbox (recipient_type, recipient_id, type, payload)
VALUES ('rider', $1, 'RIDER_ORDER_REVOKED', $2::jsonb)`,
			riderID, string(payload)); err != nil {
			return fmt.Errorf("dispatch: insert RIDER_ORDER_REVOKED outbox row for rider %s: %w", riderID, err)
		}

		// 6. Durably mark the READY order immediately due for dispatch when no
		// active offer exists.
		var hasActiveOffer bool
		if err := tx.QueryRow(ctx, `
SELECT EXISTS (
  SELECT 1 FROM offers WHERE order_id = $1 AND status = 'OFFERED'
)`, orderID).Scan(&hasActiveOffer); err != nil {
			return fmt.Errorf("dispatch: check active offers for order %s: %w", orderID, err)
		}
		reenqueue := !hasActiveOffer
		if reenqueue {
			if _, err := tx.Exec(ctx, `
INSERT INTO dispatch_state (order_id, attempt, last_enqueued_at, next_attempt_at)
VALUES ($1, 0, NULL, now())
ON CONFLICT (order_id) DO UPDATE
  SET attempt = 0,
      last_enqueued_at = NULL,
      next_attempt_at = now()`, orderID); err != nil {
				return fmt.Errorf("dispatch: upsert dispatch_state for lease-revoked order %s: %w", orderID, err)
			}
		}

		outcome = RevokeAssignmentOutcome{
			Revoked:      true,
			AssignmentID: assignmentID,
			OrderID:      orderID,
			CityID:       orderCityID,
			RiderID:      riderID,
			FencingToken: fencingToken,
			RevokedAt:    revokedAt,
			Reenqueue:    reenqueue,
		}
		return nil
	})
	if err != nil {
		return RevokeAssignmentOutcome{}, err
	}
	return outcome, nil
}

// LeaseSweeper revokes ACTIVE assignments on READY orders whose rider stopped
// pinging past ASSIGNMENT_LEASE_SECONDS (or past assignments.lease_expires_at
// strictly when pos:{rider_id} is missing in Redis). After commit it removes
// the order from orders_of:rider:{rider_id}, publishes an assignment REVOKED
// event, and re-enqueues the order for dispatch (PLAN §4.4, §8.7, §10).
//
// OUT-OF-BRIEF: A4 (rider silent after accepting and before pickup; see
// docs/ambiguous-not-focused.md).
type LeaseSweeper struct {
	store        leaseStore
	tracking     leaseTracking
	enqueuer     DispatchEnqueuer
	publisher    tracking.Publisher
	clock        clock.Clock
	interval     time.Duration
	leaseTimeout time.Duration
	batchSize    int
}

// NewLeaseSweeper creates a LeaseSweeper backed by pool, trackingStore, and
// enqueuer.
func NewLeaseSweeper(pool *pgxpool.Pool, trackingStore leaseTracking, enqueuer DispatchEnqueuer) *LeaseSweeper {
	var store leaseStore
	if pool != nil {
		store = NewLeaseStore(pool)
	}
	return newLeaseSweeperWithDeps(store, trackingStore, enqueuer)
}

func newLeaseSweeperWithDeps(store leaseStore, trackingStore leaseTracking, enqueuer DispatchEnqueuer) *LeaseSweeper {
	return &LeaseSweeper{
		store:        store,
		tracking:     trackingStore,
		enqueuer:     enqueuer,
		clock:        clock.System{},
		interval:     DefaultLeaseSweepInterval,
		leaseTimeout: DefaultLeaseTimeout,
		batchSize:    DefaultLeaseSweepBatchSize,
	}
}

// WithInterval configures the sweep interval. Non-positive values are ignored.
func (s *LeaseSweeper) WithInterval(d time.Duration) *LeaseSweeper {
	if d > 0 {
		s.interval = d
	}
	return s
}

// WithLeaseTimeout configures ASSIGNMENT_LEASE_SECONDS. Non-positive values
// are ignored.
func (s *LeaseSweeper) WithLeaseTimeout(d time.Duration) *LeaseSweeper {
	if d > 0 {
		s.leaseTimeout = d
	}
	return s
}

// WithBatchSize configures how many assignments are fetched per keyset page.
// Non-positive values are ignored.
func (s *LeaseSweeper) WithBatchSize(n int) *LeaseSweeper {
	if n > 0 {
		s.batchSize = n
	}
	return s
}

// WithClock configures the clock compared against pos:{rider_id}.ts.
func (s *LeaseSweeper) WithClock(clk clock.Clock) *LeaseSweeper {
	if clk != nil {
		s.clock = clk
	}
	return s
}

// WithPublisher configures the post-commit tracking event publisher.
func (s *LeaseSweeper) WithPublisher(p tracking.Publisher) *LeaseSweeper {
	s.publisher = p
	return s
}

// SweepOnce scans ACTIVE assignments on READY orders in keyset-paginated
// batches, checks pos:{rider_id} in Redis (falling back to
// assignments.lease_expires_at only when pos: is missing), revokes expired
// assignments, and runs best-effort post-commit tracking cleanup, event
// publishing, and re-enqueue. It returns how many assignments were revoked.
func (s *LeaseSweeper) SweepOnce(ctx context.Context) (int, error) {
	if s == nil || s.store == nil || s.tracking == nil {
		return 0, errors.New("dispatch: lease sweeper dependencies are not configured")
	}
	batchSize := s.batchSize
	if batchSize <= 0 {
		batchSize = DefaultLeaseSweepBatchSize
	}
	leaseTimeout := s.leaseTimeout
	if leaseTimeout <= 0 {
		leaseTimeout = DefaultLeaseTimeout
	}
	clk := s.clock
	if clk == nil {
		clk = clock.System{}
	}
	leaseMs := leaseTimeout.Milliseconds()

	var (
		revoked int
		errs    []error
		afterID string
	)
	for {
		batch, err := s.store.ListReadyActiveAssignmentsBatch(ctx, afterID, batchSize)
		if err != nil {
			errs = append(errs, err)
			return revoked, errors.Join(errs...)
		}
		if len(batch) == 0 {
			break
		}

		for _, c := range batch {
			// Advance the keyset cursor before processing so a failing row
			// cannot stall the current pass; the next sweep retries it.
			afterID = c.AssignmentID

			pos, found, err := s.tracking.GetRiderPos(ctx, c.RiderID)
			if err != nil {
				// Never treat a Redis error as missing pos: (PLAN §4.4).
				errs = append(errs, fmt.Errorf("dispatch: read pos for rider %s: %w", c.RiderID, err))
				continue
			}

			var requireDBLeaseExpired bool
			if found {
				nowMs := clk.Now().UnixMilli()
				if nowMs-pos.TS <= leaseMs {
					continue
				}
				requireDBLeaseExpired = false
			} else {
				if !c.DBLeaseExpired {
					continue
				}
				requireDBLeaseExpired = true
			}

			outcome, err := s.store.RevokeExpiredAssignment(ctx, c.AssignmentID, c.OrderID, requireDBLeaseExpired)
			if err != nil {
				errs = append(errs, err)
				continue
			}
			if !outcome.Revoked {
				continue
			}
			revoked++
			if err := s.afterRevokeCommit(ctx, outcome); err != nil {
				errs = append(errs, err)
			}
		}

		if len(batch) < batchSize {
			break
		}
	}
	return revoked, errors.Join(errs...)
}

func (s *LeaseSweeper) afterRevokeCommit(ctx context.Context, outcome RevokeAssignmentOutcome) error {
	postCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), reenqueueTimeout)
	defer cancel()

	var errs []error
	// Remove only orders_of:rider:{rider_id}; ordergeo: stays intact because
	// the order remains READY for reassignment (PLAN §6, T20).
	if err := s.tracking.RemoveRiderOrder(postCtx, outcome.RiderID, outcome.OrderID); err != nil {
		errs = append(errs, fmt.Errorf("dispatch: remove revoked order %s from rider %s tracking: %w", outcome.OrderID, outcome.RiderID, err))
	}

	if s.publisher != nil {
		rID := outcome.RiderID
		aID := outcome.AssignmentID
		token := outcome.FencingToken
		ev, err := tracking.NewAssignmentEvent(tracking.AssignmentPayload{
			OrderID:      outcome.OrderID,
			RiderID:      &rID,
			Status:       string(types.AssignmentRevoked),
			AssignmentID: &aID,
			FencingToken: &token,
			At:           outcome.RevokedAt.UTC(),
		})
		if err != nil {
			errs = append(errs, fmt.Errorf("dispatch: build assignment REVOKED event for order %s: %w", outcome.OrderID, err))
		} else if err := s.publisher.PublishEvent(postCtx, outcome.OrderID, ev); err != nil {
			errs = append(errs, fmt.Errorf("dispatch: publish assignment REVOKED event for order %s: %w", outcome.OrderID, err))
		}
	}

	if outcome.Reenqueue {
		if s.enqueuer == nil {
			log.Printf("dispatch: enqueuer not configured for re-enqueue of lease-revoked order %s", outcome.OrderID)
		} else if err := s.enqueuer.EnqueueReady(postCtx, outcome.OrderID, outcome.CityID); err != nil {
			errs = append(errs, fmt.Errorf("dispatch: re-enqueue order %s after lease revocation: %w", outcome.OrderID, err))
		}
	}
	return errors.Join(errs...)
}

// Run executes SweepOnce on the configured interval until ctx is cancelled.
func (s *LeaseSweeper) Run(ctx context.Context) {
	interval := s.interval
	if interval <= 0 {
		interval = DefaultLeaseSweepInterval
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if _, err := s.SweepOnce(ctx); err != nil && ctx.Err() == nil {
				log.Printf("dispatch: lease sweep: %v", err)
			}
		}
	}
}
