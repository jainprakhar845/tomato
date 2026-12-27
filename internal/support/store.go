// Package support implements the deterministic, tool-backed support endpoint
// POST /api/support/ask (PLAN §7 #9, T22).
//
// OUT-OF-BRIEF: A5 (post-pickup unreachable rider support), A6 (deterministic
// tool pipeline and delay classification; see docs/ambiguous-not-focused.md).
package support

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/jainprakhar845/tomato/internal/types"
)

// ErrOrderNotFound is returned when no matching order is visible to the caller.
var ErrOrderNotFound = errors.New("order not found")

// ErrAmbiguousIdempotencyKey is returned when an admin looks up an order by an
// idempotency key that belongs to more than one customer's order.
var ErrAmbiguousIdempotencyKey = errors.New("multiple orders match idempotency key")

// OrderSnapshot holds the order columns returned by the get_order tool.
type OrderSnapshot struct {
	ID                 string
	CityID             string
	RestaurantID       string
	CustomerID         string
	IdempotencyKey     string
	Status             types.OrderStatus
	CancelReason       *types.CancelReason
	Total              float64
	DeliveryLat        float64
	DeliveryLng        float64
	ActiveAssignmentID *string
	PlacedAt           time.Time
	AcceptedAt         *time.Time
	ReadyAt            *time.Time
	PickedUpAt         *time.Time
	DeliveredAt        *time.Time
	CancelledAt        *time.Time
}

// AssignmentSnapshot holds the assignment and rider metadata returned by the
// get_assignment tool.
type AssignmentSnapshot struct {
	ID            string
	OrderID       string
	RiderID       string
	Status        string
	RiderPhone    *string
	RiderIsOnline bool
	CreatedAt     time.Time
	EndedAt       *time.Time
}

// Store executes read-only Postgres queries for the support tools. All SQL for
// the support module lives here.
type Store struct {
	pool *pgxpool.Pool
}

// NewStore returns a Store backed by pool.
func NewStore(pool *pgxpool.Pool) *Store {
	return &Store{pool: pool}
}

const orderSnapshotColumns = `id, city_id, restaurant_id, customer_id,
	idempotency_key, status, cancel_reason, total, delivery_lat, delivery_lng,
	active_assignment_id, placed_at, accepted_at, ready_at, picked_up_at,
	delivered_at, cancelled_at`

// GetOrderByID returns the order with the given UUID. When customerID is
// non-empty the query is scoped to that customer so callers cannot probe other
// customers' orders.
func (s *Store) GetOrderByID(ctx context.Context, orderID, customerID string) (OrderSnapshot, error) {
	if s == nil || s.pool == nil {
		return OrderSnapshot{}, errors.New("support: store pool is nil")
	}
	var row pgx.Row
	if customerID != "" {
		row = s.pool.QueryRow(ctx,
			`SELECT `+orderSnapshotColumns+` FROM orders WHERE id = $1 AND customer_id = $2`,
			orderID, customerID,
		)
	} else {
		row = s.pool.QueryRow(ctx,
			`SELECT `+orderSnapshotColumns+` FROM orders WHERE id = $1`,
			orderID,
		)
	}
	order, err := scanOrderSnapshot(row)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return OrderSnapshot{}, ErrOrderNotFound
		}
		return OrderSnapshot{}, fmt.Errorf("support: get order %s: %w", orderID, err)
	}
	return order, nil
}

// GetOrderByIdempotencyKey returns the order matching key. When customerID is
// non-empty the lookup is scoped to that customer (matching the UNIQUE
// (customer_id, idempotency_key) constraint). When customerID is empty (admin)
// and more than one customer shares the key, it returns
// ErrAmbiguousIdempotencyKey instead of guessing.
func (s *Store) GetOrderByIdempotencyKey(ctx context.Context, key, customerID string) (OrderSnapshot, error) {
	if s == nil || s.pool == nil {
		return OrderSnapshot{}, errors.New("support: store pool is nil")
	}
	if customerID != "" {
		order, err := scanOrderSnapshot(s.pool.QueryRow(ctx,
			`SELECT `+orderSnapshotColumns+` FROM orders WHERE customer_id = $1 AND idempotency_key = $2`,
			customerID, key,
		))
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return OrderSnapshot{}, ErrOrderNotFound
			}
			return OrderSnapshot{}, fmt.Errorf("support: get order by idempotency key: %w", err)
		}
		return order, nil
	}

	rows, err := s.pool.Query(ctx,
		`SELECT `+orderSnapshotColumns+` FROM orders WHERE idempotency_key = $1 LIMIT 2`,
		key,
	)
	if err != nil {
		return OrderSnapshot{}, fmt.Errorf("support: get order by idempotency key: %w", err)
	}
	defer rows.Close()

	var matches []OrderSnapshot
	for rows.Next() {
		order, err := scanOrderSnapshot(rows)
		if err != nil {
			return OrderSnapshot{}, fmt.Errorf("support: scan order by idempotency key: %w", err)
		}
		matches = append(matches, order)
	}
	if err := rows.Err(); err != nil {
		return OrderSnapshot{}, fmt.Errorf("support: iterate orders by idempotency key: %w", err)
	}
	switch len(matches) {
	case 0:
		return OrderSnapshot{}, ErrOrderNotFound
	case 1:
		return matches[0], nil
	default:
		return OrderSnapshot{}, ErrAmbiguousIdempotencyKey
	}
}

// GetAssignment loads the assignment referenced by orders.active_assignment_id
// together with the assigned rider's phone number and online flag.
func (s *Store) GetAssignment(ctx context.Context, assignmentID, orderID string) (AssignmentSnapshot, error) {
	if s == nil || s.pool == nil {
		return AssignmentSnapshot{}, errors.New("support: store pool is nil")
	}
	const query = `
SELECT a.id, a.order_id, a.rider_id, a.status, r.phone, r.is_online, a.created_at, a.ended_at
FROM assignments a
JOIN riders r ON r.id = a.rider_id
WHERE a.id = $1 AND a.order_id = $2`

	var a AssignmentSnapshot
	if err := s.pool.QueryRow(ctx, query, assignmentID, orderID).Scan(
		&a.ID,
		&a.OrderID,
		&a.RiderID,
		&a.Status,
		&a.RiderPhone,
		&a.RiderIsOnline,
		&a.CreatedAt,
		&a.EndedAt,
	); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return AssignmentSnapshot{}, ErrOrderNotFound
		}
		return AssignmentSnapshot{}, fmt.Errorf("support: get assignment %s for order %s: %w", assignmentID, orderID, err)
	}
	return a, nil
}

func scanOrderSnapshot(row pgx.Row) (OrderSnapshot, error) {
	var (
		o            OrderSnapshot
		status       string
		cancelReason *string
	)
	if err := row.Scan(
		&o.ID,
		&o.CityID,
		&o.RestaurantID,
		&o.CustomerID,
		&o.IdempotencyKey,
		&status,
		&cancelReason,
		&o.Total,
		&o.DeliveryLat,
		&o.DeliveryLng,
		&o.ActiveAssignmentID,
		&o.PlacedAt,
		&o.AcceptedAt,
		&o.ReadyAt,
		&o.PickedUpAt,
		&o.DeliveredAt,
		&o.CancelledAt,
	); err != nil {
		return OrderSnapshot{}, err
	}
	o.Status = types.OrderStatus(status)
	if cancelReason != nil {
		r := types.CancelReason(*cancelReason)
		o.CancelReason = &r
	}
	return o, nil
}
