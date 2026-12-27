package dispatch

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/jainprakhar845/tomato/internal/platform/postgres"
	"github.com/jainprakhar845/tomato/internal/types"
)

// Offer and assignment sentinel errors.
//
// Job-stop errors tell the dispatch worker (T13) to stop trying candidates for
// the order and XACK the message; candidate-skip errors tell it to skip only
// that rider and try the next candidate.
var (
	// Job-stop errors returned by CreateOffer.
	ErrOrderNotFound        = errors.New("order not found")
	ErrCityMismatch         = errors.New("order city does not match job city")
	ErrOrderNotDispatchable = errors.New("order is not ready for dispatch")
	ErrOrderHasActiveOffer  = errors.New("order already has an active offer")

	// Candidate-skip errors returned by CreateOffer.
	ErrRiderUnavailable = errors.New("rider unavailable for order")
	ErrRiderAtCapacity  = errors.New("rider is at capacity")

	// Accept and list errors.
	ErrOfferNotFound    = errors.New("offer not found")
	ErrOfferExpired     = errors.New("offer has expired")
	ErrOfferRevoked     = errors.New("offer has been revoked")
	ErrOfferConflict    = errors.New("offer cannot be accepted")
	ErrCapacityExceeded = errors.New("rider capacity exceeded")
	ErrRiderNotFound    = errors.New("rider not found in city")
)

const (
	uniqueViolationCode           = "23505"
	constraintOneActiveOffer      = "one_active_offer_per_order"
	constraintOneActiveAssignment = "one_active_assignment_per_order"
)

// CreateOfferParams holds validated arguments for OfferStore.CreateOffer.
type CreateOfferParams struct {
	OrderID        string
	ExpectedCityID string
	RiderID        string
	OfferTTL       time.Duration
}

// AcceptOfferParams holds validated arguments for OfferStore.AcceptOffer.
type AcceptOfferParams struct {
	OfferID         string
	RiderID         string
	CallerCityID    string
	DBLeaseFallback time.Duration
}

type acceptOutcomeKind int

const (
	acceptOutcomeAccepted acceptOutcomeKind = iota + 1
	acceptOutcomeExpired
	acceptOutcomeCapacityExceeded
)

// AcceptOfferOutcome captures the committed result of OfferStore.AcceptOffer.
// Separating committed non-accept outcomes (lazy EXPIRED, CAPACITY revocation)
// from returned errors ensures postgres.RunInTx commits instead of rolling back.
type AcceptOfferOutcome struct {
	Kind         acceptOutcomeKind
	OfferID      string
	OrderID      string
	CityID       string
	RiderID      string
	AssignmentID string
	FencingToken int64
	OrderStatus  string
	RestLat      float64
	RestLng      float64
	DestLat      float64
	DestLng      float64
	Reenqueue    bool
}

// OfferStore owns all SQL for offers and assignments.
type OfferStore struct {
	pool *pgxpool.Pool
}

// NewOfferStore returns an OfferStore backed by pool.
func NewOfferStore(pool *pgxpool.Pool) *OfferStore {
	return &OfferStore{pool: pool}
}

// CreateOffer creates one OFFERED row for (order, rider) in a single Read
// Committed transaction following the global lock order (order -> rider, a
// subset of order -> offer -> rider -> assignment; docs/PLAN.md §8.1, §8.3).
//
// Freshness (ping:) is checked by the dispatch worker before calling
// CreateOffer; riders.is_online is intentionally not checked here because
// RecordLocation writes ping: to Redis before updating Postgres (A8).
func (s *OfferStore) CreateOffer(ctx context.Context, params CreateOfferParams) (types.Offer, error) {
	if s == nil || s.pool == nil {
		return types.Offer{}, errors.New("dispatch: offer store pool is nil")
	}

	var created types.Offer
	err := postgres.RunInTx(ctx, s.pool, func(tx pgx.Tx) error {
		var (
			orderCityID        string
			orderStatus        string
			activeAssignmentID *string
		)
		if err := tx.QueryRow(ctx, `
SELECT city_id, status, active_assignment_id
FROM orders
WHERE id = $1
FOR UPDATE`, params.OrderID).Scan(&orderCityID, &orderStatus, &activeAssignmentID); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return fmt.Errorf("%w: %s", ErrOrderNotFound, params.OrderID)
			}
			return fmt.Errorf("dispatch: lock order %s: %w", params.OrderID, err)
		}
		if orderCityID != params.ExpectedCityID {
			return fmt.Errorf("%w: order %s", ErrCityMismatch, params.OrderID)
		}
		if orderStatus != string(types.StatusReady) || activeAssignmentID != nil {
			return fmt.Errorf("%w: order %s status=%s", ErrOrderNotDispatchable, params.OrderID, orderStatus)
		}

		var hasActiveOffer bool
		if err := tx.QueryRow(ctx, `
SELECT EXISTS (
  SELECT 1 FROM offers WHERE order_id = $1 AND status = 'OFFERED'
)`, params.OrderID).Scan(&hasActiveOffer); err != nil {
			return fmt.Errorf("dispatch: check active offer for order %s: %w", params.OrderID, err)
		}
		if hasActiveOffer {
			return fmt.Errorf("%w: order %s", ErrOrderHasActiveOffer, params.OrderID)
		}

		var (
			riderCityID string
			capacity    int
		)
		if err := tx.QueryRow(ctx, `
SELECT city_id, capacity
FROM riders
WHERE id = $1
FOR UPDATE`, params.RiderID).Scan(&riderCityID, &capacity); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return fmt.Errorf("%w: rider %s not found", ErrRiderUnavailable, params.RiderID)
			}
			return fmt.Errorf("dispatch: lock rider %s: %w", params.RiderID, err)
		}
		if riderCityID != orderCityID {
			return fmt.Errorf("%w: rider %s belongs to another city", ErrRiderUnavailable, params.RiderID)
		}

		var inFlight int
		if err := tx.QueryRow(ctx, `
SELECT
  (SELECT count(*) FROM assignments WHERE rider_id = $1 AND status = 'ACTIVE') +
  (SELECT count(*) FROM offers WHERE rider_id = $1 AND status = 'OFFERED')`,
			params.RiderID).Scan(&inFlight); err != nil {
			return fmt.Errorf("dispatch: count in-flight work for rider %s: %w", params.RiderID, err)
		}
		if inFlight >= capacity {
			return fmt.Errorf("%w: rider %s (%d/%d)", ErrRiderAtCapacity, params.RiderID, inFlight, capacity)
		}

		offer, err := scanOffer(tx.QueryRow(ctx, `
INSERT INTO offers (order_id, rider_id, status, expires_at)
VALUES ($1, $2, 'OFFERED', now() + make_interval(secs => $3))
RETURNING id, order_id, rider_id, status, revoke_reason, created_at, expires_at, accepted_at, ended_at`,
			params.OrderID,
			params.RiderID,
			params.OfferTTL.Seconds(),
		))
		if err != nil {
			if isUniqueViolation(err, constraintOneActiveOffer) {
				return fmt.Errorf("%w: order %s", ErrOrderHasActiveOffer, params.OrderID)
			}
			return fmt.Errorf("dispatch: insert offer for order %s rider %s: %w", params.OrderID, params.RiderID, err)
		}

		if _, err := tx.Exec(ctx, `
UPDATE dispatch_state
SET attempt = 0
WHERE order_id = $1`, params.OrderID); err != nil {
			return fmt.Errorf("dispatch: reset dispatch_state attempt for order %s: %w", params.OrderID, err)
		}

		created = offer
		return nil
	})
	if err != nil {
		return types.Offer{}, err
	}
	return created, nil
}

// ListActiveOffersForRider returns OFFERED offers for riderID that have not
// expired according to the database clock. It verifies that riderID belongs to
// cityID so a token with a mismatched city claim gets ErrRiderNotFound (401).
func (s *OfferStore) ListActiveOffersForRider(ctx context.Context, riderID, cityID string) ([]types.RiderOfferSummary, error) {
	if s == nil || s.pool == nil {
		return nil, errors.New("dispatch: offer store pool is nil")
	}

	var exists bool
	if err := s.pool.QueryRow(ctx, `
SELECT EXISTS (SELECT 1 FROM riders WHERE id = $1 AND city_id = $2)`,
		riderID, cityID).Scan(&exists); err != nil {
		return nil, fmt.Errorf("dispatch: verify rider %s in city %s: %w", riderID, cityID, err)
	}
	if !exists {
		return nil, fmt.Errorf("%w: rider %s in city %s", ErrRiderNotFound, riderID, cityID)
	}

	rows, err := s.pool.Query(ctx, `
SELECT id, order_id
FROM offers
WHERE rider_id = $1
  AND status = 'OFFERED'
  AND expires_at > now()
ORDER BY created_at ASC, id ASC`, riderID)
	if err != nil {
		return nil, fmt.Errorf("dispatch: list active offers for rider %s: %w", riderID, err)
	}
	defer rows.Close()

	offers := make([]types.RiderOfferSummary, 0)
	for rows.Next() {
		var item types.RiderOfferSummary
		if err := rows.Scan(&item.OfferID, &item.OrderID); err != nil {
			return nil, fmt.Errorf("dispatch: scan offer summary: %w", err)
		}
		offers = append(offers, item)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("dispatch: iterate offer summaries: %w", err)
	}
	return offers, nil
}

// AcceptOffer executes the accept transaction in global lock order
// (order -> offer -> rider -> assignment; docs/PLAN.md §8.1, §8.4).
//
// When the offer is lazily expired or revoked for CAPACITY, the callback
// returns nil so postgres.RunInTx commits the state change, and the caller
// receives the corresponding AcceptOfferOutcome with Reenqueue set.
func (s *OfferStore) AcceptOffer(ctx context.Context, params AcceptOfferParams) (AcceptOfferOutcome, error) {
	if s == nil || s.pool == nil {
		return AcceptOfferOutcome{}, errors.New("dispatch: offer store pool is nil")
	}

	var outcome AcceptOfferOutcome
	err := postgres.RunInTx(ctx, s.pool, func(tx pgx.Tx) error {
		// Verify the caller's rider id and city claim before reading any offer
		// row, matching T09's identity check.
		var callerExists bool
		if err := tx.QueryRow(ctx, `
SELECT EXISTS (SELECT 1 FROM riders WHERE id = $1 AND city_id = $2)`,
			params.RiderID, params.CallerCityID).Scan(&callerExists); err != nil {
			return fmt.Errorf("dispatch: verify rider %s in city %s: %w", params.RiderID, params.CallerCityID, err)
		}
		if !callerExists {
			return fmt.Errorf("%w: rider %s in city %s", ErrRiderNotFound, params.RiderID, params.CallerCityID)
		}

		// Unlocked lookup of immutable offers.order_id so the order lock is
		// always acquired first.
		var orderID string
		if err := tx.QueryRow(ctx, `SELECT order_id FROM offers WHERE id = $1`, params.OfferID).Scan(&orderID); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return fmt.Errorf("%w: %s", ErrOfferNotFound, params.OfferID)
			}
			return fmt.Errorf("dispatch: lookup offer %s: %w", params.OfferID, err)
		}

		// 1. Lock order row.
		var (
			orderCityID        string
			restaurantID       string
			orderStatus        string
			fencingToken       int64
			activeAssignmentID *string
			destLat            float64
			destLng            float64
		)
		if err := tx.QueryRow(ctx, `
SELECT city_id, restaurant_id, status, fencing_token, active_assignment_id, delivery_lat, delivery_lng
FROM orders
WHERE id = $1
FOR UPDATE`, orderID).Scan(&orderCityID, &restaurantID, &orderStatus, &fencingToken, &activeAssignmentID, &destLat, &destLng); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return fmt.Errorf("%w: %s", ErrOfferNotFound, params.OfferID)
			}
			return fmt.Errorf("dispatch: lock order %s: %w", orderID, err)
		}

		// 2. Lock offer row.
		var (
			offerOrderID string
			offerRiderID string
			offerStatus  string
			notExpired   bool
		)
		if err := tx.QueryRow(ctx, `
SELECT order_id, rider_id, status, (expires_at > now())
FROM offers
WHERE id = $1
FOR UPDATE`, params.OfferID).Scan(&offerOrderID, &offerRiderID, &offerStatus, &notExpired); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return fmt.Errorf("%w: %s", ErrOfferNotFound, params.OfferID)
			}
			return fmt.Errorf("dispatch: lock offer %s: %w", params.OfferID, err)
		}
		if offerOrderID != orderID {
			return fmt.Errorf("%w: offer %s order mismatch", ErrOfferConflict, params.OfferID)
		}

		// Precedence:
		// 1. ownership (offer.rider_id != caller -> 409 CONFLICT for R10)
		// 2. terminal offer status (REVOKED -> OFFER_REVOKED, ACCEPTED -> CONFLICT, EXPIRED -> OFFER_EXPIRED)
		// 3. OFFERED with expires_at <= now() -> lazy expire commit + OFFER_EXPIRED
		// 4. order not READY or already assigned -> CONFLICT
		// 5. rider ACTIVE >= capacity -> REVOKED/CAPACITY commit + CAPACITY_EXCEEDED
		if offerRiderID != params.RiderID {
			return fmt.Errorf("%w: offer %s belongs to another rider", ErrOfferConflict, params.OfferID)
		}
		switch types.OfferStatus(offerStatus) {
		case types.OfferRevoked:
			return fmt.Errorf("%w: %s", ErrOfferRevoked, params.OfferID)
		case types.OfferAccepted:
			return fmt.Errorf("%w: offer %s already accepted", ErrOfferConflict, params.OfferID)
		case types.OfferExpired:
			return fmt.Errorf("%w: %s", ErrOfferExpired, params.OfferID)
		case types.OfferOffered:
		default:
			return fmt.Errorf("%w: offer %s status=%s", ErrOfferConflict, params.OfferID, offerStatus)
		}

		if !notExpired {
			tag, err := tx.Exec(ctx, `
UPDATE offers
SET status = 'EXPIRED', ended_at = now()
WHERE id = $1 AND status = 'OFFERED'`, params.OfferID)
			if err != nil {
				return fmt.Errorf("dispatch: expire offer %s: %w", params.OfferID, err)
			}
			if tag.RowsAffected() != 1 {
				return fmt.Errorf("%w: offer %s could not be expired", ErrOfferConflict, params.OfferID)
			}
			outcome = AcceptOfferOutcome{
				Kind:      acceptOutcomeExpired,
				OfferID:   params.OfferID,
				OrderID:   orderID,
				CityID:    orderCityID,
				Reenqueue: orderStatus == string(types.StatusReady) && activeAssignmentID == nil,
			}
			// Return nil so RunInTx commits the EXPIRED transition.
			return nil
		}

		if orderStatus != string(types.StatusReady) || activeAssignmentID != nil {
			return fmt.Errorf("%w: order %s is not available (status=%s)", ErrOfferConflict, orderID, orderStatus)
		}

		// 3. Lock rider row and check ACTIVE assignments only (§8.4).
		var (
			riderCityID string
			capacity    int
		)
		if err := tx.QueryRow(ctx, `
SELECT city_id, capacity
FROM riders
WHERE id = $1
FOR UPDATE`, params.RiderID).Scan(&riderCityID, &capacity); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return fmt.Errorf("%w: rider %s", ErrRiderNotFound, params.RiderID)
			}
			return fmt.Errorf("dispatch: lock rider %s: %w", params.RiderID, err)
		}
		if riderCityID != params.CallerCityID {
			return fmt.Errorf("%w: rider %s in city %s", ErrRiderNotFound, params.RiderID, params.CallerCityID)
		}
		if riderCityID != orderCityID {
			return fmt.Errorf("%w: rider %s belongs to another city", ErrOfferConflict, params.RiderID)
		}

		var activeCount int
		if err := tx.QueryRow(ctx, `
SELECT count(*)
FROM assignments
WHERE rider_id = $1 AND status = 'ACTIVE'`, params.RiderID).Scan(&activeCount); err != nil {
			return fmt.Errorf("dispatch: count active assignments for rider %s: %w", params.RiderID, err)
		}
		if activeCount >= capacity {
			tag, err := tx.Exec(ctx, `
UPDATE offers
SET status = 'REVOKED', revoke_reason = 'CAPACITY', ended_at = now()
WHERE id = $1 AND status = 'OFFERED'`, params.OfferID)
			if err != nil {
				return fmt.Errorf("dispatch: revoke offer %s for capacity: %w", params.OfferID, err)
			}
			if tag.RowsAffected() != 1 {
				return fmt.Errorf("%w: offer %s could not be revoked", ErrOfferConflict, params.OfferID)
			}
			outcome = AcceptOfferOutcome{
				Kind:      acceptOutcomeCapacityExceeded,
				OfferID:   params.OfferID,
				OrderID:   orderID,
				CityID:    orderCityID,
				Reenqueue: true,
			}
			// Return nil so RunInTx commits the CAPACITY revocation.
			return nil
		}

		// 4. Insert assignment before updating orders.active_assignment_id
		// because orders_active_assignment_fk is non-deferrable.
		newToken := fencingToken + 1
		var assignmentID string
		if err := tx.QueryRow(ctx, `
INSERT INTO assignments (order_id, rider_id, fencing_token, status, lease_expires_at)
VALUES ($1, $2, $3, 'ACTIVE', now() + make_interval(secs => $4))
RETURNING id`,
			orderID,
			params.RiderID,
			newToken,
			params.DBLeaseFallback.Seconds(),
		).Scan(&assignmentID); err != nil {
			if isUniqueViolation(err, constraintOneActiveAssignment) {
				return fmt.Errorf("%w: order %s already assigned", ErrOfferConflict, orderID)
			}
			return fmt.Errorf("dispatch: insert assignment for order %s rider %s: %w", orderID, params.RiderID, err)
		}

		offerTag, err := tx.Exec(ctx, `
UPDATE offers
SET status = 'ACCEPTED', accepted_at = now(), ended_at = now()
WHERE id = $1 AND status = 'OFFERED'`, params.OfferID)
		if err != nil {
			return fmt.Errorf("dispatch: mark offer %s accepted: %w", params.OfferID, err)
		}
		if offerTag.RowsAffected() != 1 {
			return fmt.Errorf("%w: offer %s could not be accepted", ErrOfferConflict, params.OfferID)
		}

		orderTag, err := tx.Exec(ctx, `
UPDATE orders
SET active_assignment_id = $1, fencing_token = $2, updated_at = now()
WHERE id = $3 AND status = 'READY' AND active_assignment_id IS NULL`,
			assignmentID, newToken, orderID)
		if err != nil {
			return fmt.Errorf("dispatch: attach assignment %s to order %s: %w", assignmentID, orderID, err)
		}
		if orderTag.RowsAffected() != 1 {
			return fmt.Errorf("%w: order %s already assigned or no longer ready", ErrOfferConflict, orderID)
		}

		// Read immutable restaurant coordinates for post-commit ordergeo:
		// caching (T20). No row lock is taken on restaurants.
		var restLat, restLng float64
		if err := tx.QueryRow(ctx, `SELECT lat, lng FROM restaurants WHERE id = $1`, restaurantID).
			Scan(&restLat, &restLng); err != nil {
			return fmt.Errorf("dispatch: lookup restaurant %s coordinates for order %s: %w", restaurantID, orderID, err)
		}

		outcome = AcceptOfferOutcome{
			Kind:         acceptOutcomeAccepted,
			OfferID:      params.OfferID,
			OrderID:      orderID,
			CityID:       orderCityID,
			RiderID:      params.RiderID,
			AssignmentID: assignmentID,
			FencingToken: newToken,
			OrderStatus:  orderStatus,
			RestLat:      restLat,
			RestLng:      restLng,
			DestLat:      destLat,
			DestLng:      destLng,
		}
		return nil
	})
	if err != nil {
		return AcceptOfferOutcome{}, err
	}
	return outcome, nil
}

func scanOffer(row pgx.Row) (types.Offer, error) {
	var (
		o            types.Offer
		status       string
		revokeReason *string
		acceptedAt   *time.Time
		endedAt      *time.Time
	)
	if err := row.Scan(
		&o.ID,
		&o.OrderID,
		&o.RiderID,
		&status,
		&revokeReason,
		&o.CreatedAt,
		&o.ExpiresAt,
		&acceptedAt,
		&endedAt,
	); err != nil {
		return types.Offer{}, err
	}
	o.Status = types.OfferStatus(status)
	if revokeReason != nil {
		r := types.RevokeReason(*revokeReason)
		o.RevokeReason = &r
	}
	o.AcceptedAt = acceptedAt
	o.EndedAt = endedAt
	return o, nil
}

func isUniqueViolation(err error, constraint string) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == uniqueViolationCode && pgErr.ConstraintName == constraint
}
