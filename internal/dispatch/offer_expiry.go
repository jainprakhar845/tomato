package dispatch

import (
	"context"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/jainprakhar845/tomato/internal/platform/postgres"
	"github.com/jainprakhar845/tomato/internal/types"
)

const (
	// DefaultOfferExpiryInterval is the offer-expiry sweep interval from
	// PLAN §8.7.
	DefaultOfferExpiryInterval = 1 * time.Second
	// DefaultOfferExpiryBatchSize bounds how many expired offer candidates are
	// fetched per keyset page.
	DefaultOfferExpiryBatchSize = 500
)

// ExpiredOfferCandidate is one expired OFFERED row discovered unlocked via
// offers_sweep_idx before taking row locks in global lock order.
type ExpiredOfferCandidate struct {
	OfferID   string
	OrderID   string
	ExpiresAt time.Time
}

// ExpireOfferOutcome captures the committed result of expiring one offer.
type ExpireOfferOutcome struct {
	Expired   bool
	OrderID   string
	CityID    string
	Reenqueue bool
}

type offerExpiryStore interface {
	ListExpiredOffersBatch(ctx context.Context, afterExpiresAt *time.Time, afterID string, limit int) ([]ExpiredOfferCandidate, error)
	ExpireOffer(ctx context.Context, offerID, orderID string) (ExpireOfferOutcome, error)
}

// OfferExpiryStore owns the Postgres queries for the offer-expiry sweep.
type OfferExpiryStore struct {
	pool *pgxpool.Pool
}

// NewOfferExpiryStore returns an OfferExpiryStore backed by pool.
func NewOfferExpiryStore(pool *pgxpool.Pool) *OfferExpiryStore {
	return &OfferExpiryStore{pool: pool}
}

// ListExpiredOffersBatch returns up to limit OFFERED rows whose expires_at has
// passed according to the database clock, ordered by (expires_at, id). Keyset
// pagination ensures a failing row is skipped on the current pass without
// blocking later candidates.
func (s *OfferExpiryStore) ListExpiredOffersBatch(ctx context.Context, afterExpiresAt *time.Time, afterID string, limit int) ([]ExpiredOfferCandidate, error) {
	if s == nil || s.pool == nil {
		return nil, errors.New("dispatch: offer expiry store pool is nil")
	}
	if limit <= 0 {
		limit = DefaultOfferExpiryBatchSize
	}

	var (
		rows pgx.Rows
		err  error
	)
	if afterExpiresAt == nil {
		rows, err = s.pool.Query(ctx, `
SELECT id, order_id, expires_at
FROM offers
WHERE status = 'OFFERED'
  AND expires_at <= now()
ORDER BY expires_at ASC, id ASC
LIMIT $1`, limit)
	} else {
		rows, err = s.pool.Query(ctx, `
SELECT id, order_id, expires_at
FROM offers
WHERE status = 'OFFERED'
  AND expires_at <= now()
  AND (expires_at, id) > ($1, $2)
ORDER BY expires_at ASC, id ASC
LIMIT $3`, *afterExpiresAt, afterID, limit)
	}
	if err != nil {
		return nil, fmt.Errorf("dispatch: list expired offers: %w", err)
	}
	defer rows.Close()

	var candidates []ExpiredOfferCandidate
	for rows.Next() {
		var c ExpiredOfferCandidate
		if err := rows.Scan(&c.OfferID, &c.OrderID, &c.ExpiresAt); err != nil {
			return nil, fmt.Errorf("dispatch: scan expired offer: %w", err)
		}
		candidates = append(candidates, c)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("dispatch: iterate expired offers: %w", err)
	}
	return candidates, nil
}

// ExpireOffer marks one expired OFFERED row as EXPIRED inside a single
// transaction that follows the global lock order (order -> offer; PLAN §8.1).
// When the transition matched and the order is still READY with no active
// assignment and no other active offer, it durably upserts dispatch_state
// (attempt=0, last_enqueued_at=NULL, next_attempt_at=now()) in the same
// transaction before signaling Reenqueue, so a Redis failure or post-commit
// crash still leaves the order immediately due for T26's reconciler.
func (s *OfferExpiryStore) ExpireOffer(ctx context.Context, offerID, orderID string) (ExpireOfferOutcome, error) {
	if s == nil || s.pool == nil {
		return ExpireOfferOutcome{}, errors.New("dispatch: offer expiry store pool is nil")
	}

	var outcome ExpireOfferOutcome
	err := postgres.RunInTx(ctx, s.pool, func(tx pgx.Tx) error {
		// 1. Always lock the order row before touching offers.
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
			return fmt.Errorf("dispatch: lock order %s for offer expiry: %w", orderID, err)
		}

		// 2. Conditionally expire the offer using the database clock.
		tag, err := tx.Exec(ctx, `
UPDATE offers
SET status = 'EXPIRED', ended_at = now()
WHERE id = $1
  AND order_id = $2
  AND status = 'OFFERED'
  AND expires_at <= now()`, offerID, orderID)
		if err != nil {
			return fmt.Errorf("dispatch: expire offer %s: %w", offerID, err)
		}
		if tag.RowsAffected() != 1 {
			return nil
		}

		// 3. Re-enqueue only when the order is READY, unassigned, and has no
		// other active offer.
		reenqueue := false
		if orderStatus == string(types.StatusReady) && activeAssignmentID == nil {
			var hasActiveOffer bool
			if err := tx.QueryRow(ctx, `
SELECT EXISTS (
  SELECT 1 FROM offers WHERE order_id = $1 AND status = 'OFFERED'
)`, orderID).Scan(&hasActiveOffer); err != nil {
				return fmt.Errorf("dispatch: check active offers for order %s: %w", orderID, err)
			}
			reenqueue = !hasActiveOffer
		}

		// 4. Durably mark the order immediately due in dispatch_state inside
		// the same transaction so a post-commit Redis failure or crash cannot
		// strand the READY order.
		if reenqueue {
			if _, err := tx.Exec(ctx, `
INSERT INTO dispatch_state (order_id, attempt, last_enqueued_at, next_attempt_at)
VALUES ($1, 0, NULL, now())
ON CONFLICT (order_id) DO UPDATE
  SET attempt = 0,
      last_enqueued_at = NULL,
      next_attempt_at = now()`, orderID); err != nil {
				return fmt.Errorf("dispatch: upsert dispatch_state for expired offer order %s: %w", orderID, err)
			}
		}

		outcome = ExpireOfferOutcome{
			Expired:   true,
			OrderID:   orderID,
			CityID:    orderCityID,
			Reenqueue: reenqueue,
		}
		return nil
	})
	if err != nil {
		return ExpireOfferOutcome{}, err
	}
	return outcome, nil
}

// OfferExpirySweeper expires unanswered OFFERED rows past expires_at using the
// database clock, durably upserts dispatch_state in the same transaction for
// eligible READY orders, and performs best-effort post-commit re-enqueue
// (PLAN §8.7). If the process crashes or Redis fails after commit and before
// re-enqueue, T26's reconciler recovers the immediately due dispatch_state row.
type OfferExpirySweeper struct {
	store     offerExpiryStore
	enqueuer  DispatchEnqueuer
	interval  time.Duration
	batchSize int
}

// NewOfferExpirySweeper creates an OfferExpirySweeper backed by pool and
// enqueuer.
func NewOfferExpirySweeper(pool *pgxpool.Pool, enqueuer DispatchEnqueuer) *OfferExpirySweeper {
	var store offerExpiryStore
	if pool != nil {
		store = NewOfferExpiryStore(pool)
	}
	return newOfferExpirySweeperWithDeps(store, enqueuer)
}

func newOfferExpirySweeperWithDeps(store offerExpiryStore, enqueuer DispatchEnqueuer) *OfferExpirySweeper {
	return &OfferExpirySweeper{
		store:     store,
		enqueuer:  enqueuer,
		interval:  DefaultOfferExpiryInterval,
		batchSize: DefaultOfferExpiryBatchSize,
	}
}

// WithInterval configures the sweep interval. Non-positive values are ignored.
func (s *OfferExpirySweeper) WithInterval(d time.Duration) *OfferExpirySweeper {
	if d > 0 {
		s.interval = d
	}
	return s
}

// WithBatchSize configures how many expired offers are fetched per keyset page.
// Non-positive values are ignored.
func (s *OfferExpirySweeper) WithBatchSize(n int) *OfferExpirySweeper {
	if n > 0 {
		s.batchSize = n
	}
	return s
}

// SweepOnce scans expired OFFERED rows in keyset-paginated batches, expires
// each one under the order -> offer lock order, and re-enqueues eligible orders
// after commit. It returns how many offers were transitioned to EXPIRED.
func (s *OfferExpirySweeper) SweepOnce(ctx context.Context) (int, error) {
	if s == nil || s.store == nil {
		return 0, errors.New("dispatch: offer expiry sweeper dependencies are not configured")
	}
	batchSize := s.batchSize
	if batchSize <= 0 {
		batchSize = DefaultOfferExpiryBatchSize
	}

	var (
		expired        int
		errs           []error
		afterExpiresAt *time.Time
		afterID        string
	)
	for {
		batch, err := s.store.ListExpiredOffersBatch(ctx, afterExpiresAt, afterID, batchSize)
		if err != nil {
			errs = append(errs, err)
			return expired, errors.Join(errs...)
		}
		if len(batch) == 0 {
			break
		}

		for _, c := range batch {
			// Advance the keyset cursor before processing so a failing row
			// cannot stall or loop the current pass; the next sweep retries it.
			ts := c.ExpiresAt
			afterExpiresAt = &ts
			afterID = c.OfferID

			outcome, err := s.store.ExpireOffer(ctx, c.OfferID, c.OrderID)
			if err != nil {
				errs = append(errs, err)
				continue
			}
			if !outcome.Expired {
				continue
			}
			expired++
			if outcome.Reenqueue {
				if err := s.reenqueueAfterCommit(ctx, outcome.OrderID, outcome.CityID); err != nil {
					errs = append(errs, err)
				}
			}
		}

		if len(batch) < batchSize {
			break
		}
	}
	return expired, errors.Join(errs...)
}

func (s *OfferExpirySweeper) reenqueueAfterCommit(ctx context.Context, orderID, cityID string) error {
	if s.enqueuer == nil {
		log.Printf("dispatch: enqueuer not configured for re-enqueue of order %s", orderID)
		return nil
	}
	enqCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), reenqueueTimeout)
	defer cancel()
	if err := s.enqueuer.EnqueueReady(enqCtx, orderID, cityID); err != nil {
		return fmt.Errorf("dispatch: re-enqueue order %s after offer expiry: %w", orderID, err)
	}
	return nil
}

// Run executes SweepOnce on the configured interval until ctx is cancelled.
func (s *OfferExpirySweeper) Run(ctx context.Context) {
	interval := s.interval
	if interval <= 0 {
		interval = DefaultOfferExpiryInterval
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if _, err := s.SweepOnce(ctx); err != nil && ctx.Err() == nil {
				log.Printf("dispatch: offer expiry sweep: %v", err)
			}
		}
	}
}
