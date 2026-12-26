// Package orders contains the order service (state machine and workflows) and
// the Postgres store for the orders tables.
package orders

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

// ErrOrderNotFound is returned when an order id does not match any row.
var ErrOrderNotFound = errors.New("order not found")

// Store is the Postgres store for orders and their items. All SQL for the
// orders module lives here; the service never issues SQL directly.
type Store struct {
	pool *pgxpool.Pool
}

// NewStore returns a Store backed by pool.
func NewStore(pool *pgxpool.Pool) *Store {
	return &Store{pool: pool}
}

// orderColumns is the full column list of orders in
// db/migrations/0001_core.sql, in scanOrder order.
const orderColumns = `id, city_id, restaurant_id, customer_id, idempotency_key,
	request_hash, status, cancel_reason, total, delivery_lat, delivery_lng,
	payment_due_at, fencing_token, active_assignment_id, placed_at,
	accepted_at, ready_at, picked_up_at, delivered_at, cancelled_at,
	created_at, updated_at`

// CreateOrderParams contains the already-validated values persisted by
// Store.CreateOrder.
type CreateOrderParams struct {
	CustomerID     string
	CustomerCityID string
	RestaurantID   string
	IdempotencyKey string
	RequestHash    string
	Total          float64
	DeliveryLat    float64
	DeliveryLng    float64
	PaymentDueAt   time.Time
	Items          []CreateOrderItem
}

// CreateOrder inserts a new PLACED order and its items in one transaction.
//
// Idempotency is enforced by the UNIQUE (customer_id, idempotency_key) index.
// When an order with the same key already exists for the customer:
//   - if its request_hash matches, it returns that order with created=false;
//   - otherwise, it returns ErrIdempotencyKeyReused.
func (s *Store) CreateOrder(ctx context.Context, params CreateOrderParams) (types.Order, bool, error) {
	var (
		order   types.Order
		created bool
	)

	err := postgres.RunInTx(ctx, s.pool, func(tx pgx.Tx) error {
		var restaurantCityID string
		if err := tx.QueryRow(ctx, `SELECT city_id FROM restaurants WHERE id = $1`, params.RestaurantID).Scan(&restaurantCityID); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return fmt.Errorf("%w: %s", ErrRestaurantNotFound, params.RestaurantID)
			}
			return fmt.Errorf("orders: lookup restaurant %s: %w", params.RestaurantID, err)
		}
		if restaurantCityID != params.CustomerCityID {
			return fmt.Errorf("%w: restaurant belongs to another city", ErrCrossCityOrder)
		}

		const insertOrder = `
INSERT INTO orders (
	city_id, restaurant_id, customer_id, idempotency_key, request_hash,
	status, total, delivery_lat, delivery_lng, payment_due_at
) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
ON CONFLICT (customer_id, idempotency_key) DO NOTHING
RETURNING ` + orderColumns

		inserted, err := scanOrder(tx.QueryRow(ctx, insertOrder,
			restaurantCityID,
			params.RestaurantID,
			params.CustomerID,
			params.IdempotencyKey,
			params.RequestHash,
			string(types.StatusPlaced),
			params.Total,
			params.DeliveryLat,
			params.DeliveryLng,
			params.PaymentDueAt,
		))
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				existing, selErr := scanOrder(tx.QueryRow(ctx,
					`SELECT `+orderColumns+` FROM orders WHERE customer_id = $1 AND idempotency_key = $2`,
					params.CustomerID,
					params.IdempotencyKey,
				))
				if selErr != nil {
					return fmt.Errorf("orders: reload idempotent order: %w", selErr)
				}
				if existing.RequestHash != params.RequestHash {
					return ErrIdempotencyKeyReused
				}
				order = existing
				created = false
				return nil
			}
			var pgErr *pgconn.PgError
			if errors.As(err, &pgErr) && pgErr.Code == "23503" {
				switch pgErr.ConstraintName {
				case "orders_customer_id_fkey":
					return fmt.Errorf("%w: %s", ErrCustomerNotFound, params.CustomerID)
				case "orders_restaurant_id_fkey":
					return fmt.Errorf("%w: %s", ErrRestaurantNotFound, params.RestaurantID)
				}
			}
			return fmt.Errorf("orders: insert order: %w", err)
		}

		for i, item := range params.Items {
			if _, err := tx.Exec(ctx, `
INSERT INTO order_items (order_id, seq, item_id, name, qty, unit_price)
VALUES ($1, $2, $3, $4, $5, $6)`,
				inserted.ID,
				i+1,
				item.ItemID,
				item.Name,
				item.Qty,
				item.Price,
			); err != nil {
				return fmt.Errorf("orders: insert order item %d: %w", i+1, err)
			}
		}

		order = inserted
		created = true
		return nil
	})
	if err != nil {
		return types.Order{}, false, err
	}
	return order, created, nil
}

// TransitionParams describes one conditional status update on orders.
// CancelReason must be non-empty if and only if To is StatusCancelled.
type TransitionParams struct {
	OrderID      string
	From         types.OrderStatus
	To           types.OrderStatus
	CancelReason types.CancelReason
}

// TransitionStatus executes TransitionStatusTx inside a new transaction.
func (s *Store) TransitionStatus(ctx context.Context, params TransitionParams) (types.Order, error) {
	var updated types.Order
	err := postgres.RunInTx(ctx, s.pool, func(tx pgx.Tx) error {
		var txErr error
		updated, txErr = s.TransitionStatusTx(ctx, tx, params)
		return txErr
	})
	if err != nil {
		return types.Order{}, err
	}
	return updated, nil
}

// TransitionStatusTx conditionally transitions an order from params.From to
// params.To inside tx, setting the destination status timestamp using the
// database clock. Because the UPDATE locks the orders row first, it matches
// the global lock order (order -> offer -> rider -> assignment) and
// serializes concurrent transitions on the same order.
//
// If no row matches WHERE id = $1 AND status = $2, it checks whether the order
// exists to distinguish ErrOrderNotFound from ErrIllegalTransition.
func (s *Store) TransitionStatusTx(ctx context.Context, tx pgx.Tx, params TransitionParams) (types.Order, error) {
	var (
		query string
		args  []any
	)

	switch params.To {
	case types.StatusAccepted:
		if params.CancelReason != "" {
			return types.Order{}, fmt.Errorf("%w: cancel_reason must be empty for %s", ErrIllegalTransition, params.To)
		}
		query = `UPDATE orders SET status = $1, accepted_at = now(), updated_at = now()
			WHERE id = $2 AND status = $3 RETURNING ` + orderColumns
		args = []any{string(params.To), params.OrderID, string(params.From)}
	case types.StatusReady:
		if params.CancelReason != "" {
			return types.Order{}, fmt.Errorf("%w: cancel_reason must be empty for %s", ErrIllegalTransition, params.To)
		}
		query = `UPDATE orders SET status = $1, ready_at = now(), updated_at = now()
			WHERE id = $2 AND status = $3 RETURNING ` + orderColumns
		args = []any{string(params.To), params.OrderID, string(params.From)}
	case types.StatusPickedUp:
		if params.CancelReason != "" {
			return types.Order{}, fmt.Errorf("%w: cancel_reason must be empty for %s", ErrIllegalTransition, params.To)
		}
		query = `UPDATE orders SET status = $1, picked_up_at = now(), updated_at = now()
			WHERE id = $2 AND status = $3 RETURNING ` + orderColumns
		args = []any{string(params.To), params.OrderID, string(params.From)}
	case types.StatusDelivered:
		if params.CancelReason != "" {
			return types.Order{}, fmt.Errorf("%w: cancel_reason must be empty for %s", ErrIllegalTransition, params.To)
		}
		query = `UPDATE orders SET status = $1, delivered_at = now(), updated_at = now()
			WHERE id = $2 AND status = $3 RETURNING ` + orderColumns
		args = []any{string(params.To), params.OrderID, string(params.From)}
	case types.StatusCancelled:
		if params.CancelReason == "" {
			return types.Order{}, fmt.Errorf("%w: cancel_reason is required for CANCELLED", ErrIllegalTransition)
		}
		query = `UPDATE orders SET status = $1, cancel_reason = $2, cancelled_at = now(), updated_at = now()
			WHERE id = $3 AND status = $4 RETURNING ` + orderColumns
		args = []any{string(params.To), string(params.CancelReason), params.OrderID, string(params.From)}
	default:
		return types.Order{}, fmt.Errorf("%w: unsupported target status %s", ErrIllegalTransition, params.To)
	}

	order, err := scanOrder(tx.QueryRow(ctx, query, args...))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			var exists bool
			if checkErr := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM orders WHERE id = $1)`, params.OrderID).Scan(&exists); checkErr != nil {
				return types.Order{}, fmt.Errorf("orders: check order %s: %w", params.OrderID, checkErr)
			}
			if !exists {
				return types.Order{}, fmt.Errorf("%w: %s", ErrOrderNotFound, params.OrderID)
			}
			return types.Order{}, fmt.Errorf("%w: cannot transition order %s from %s to %s", ErrIllegalTransition, params.OrderID, params.From, params.To)
		}
		return types.Order{}, fmt.Errorf("orders: transition order %s (%s -> %s): %w", params.OrderID, params.From, params.To, err)
	}
	return order, nil
}

// MarkReady locks the order row, checks ownership and that the order is
// ACCEPTED, conditionally transitions it to READY, and upserts dispatch_state
// in the same transaction (docs/PLAN.md §8.1, §8.2).
//
// Ownership is checked before status so another restaurant receives
// ErrForbidden instead of learning the order's current state. Concurrent
// transitions serialize on the FOR UPDATE row lock.
func (s *Store) MarkReady(ctx context.Context, orderID, restaurantID string) (types.Order, error) {
	var updated types.Order
	err := postgres.RunInTx(ctx, s.pool, func(tx pgx.Tx) error {
		var (
			ownerRestaurantID string
			currentStatus     string
		)
		if err := tx.QueryRow(ctx, `SELECT restaurant_id, status FROM orders WHERE id = $1 FOR UPDATE`, orderID).
			Scan(&ownerRestaurantID, &currentStatus); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return fmt.Errorf("%w: %s", ErrOrderNotFound, orderID)
			}
			return fmt.Errorf("orders: lock order %s: %w", orderID, err)
		}
		if ownerRestaurantID != restaurantID {
			return ErrForbidden
		}
		if currentStatus != string(types.StatusAccepted) {
			return fmt.Errorf("%w: cannot transition order %s from %s to %s", ErrIllegalTransition, orderID, currentStatus, types.StatusReady)
		}

		order, err := s.TransitionStatusTx(ctx, tx, TransitionParams{
			OrderID: orderID,
			From:    types.StatusAccepted,
			To:      types.StatusReady,
		})
		if err != nil {
			return err
		}

		if _, err := tx.Exec(ctx, `
INSERT INTO dispatch_state (order_id, attempt, last_enqueued_at, next_attempt_at)
VALUES ($1, 0, NULL, now())
ON CONFLICT (order_id) DO UPDATE
  SET attempt = 0,
      next_attempt_at = now()`, order.ID); err != nil {
			return fmt.Errorf("orders: upsert dispatch_state for order %s: %w", order.ID, err)
		}

		updated = order
		return nil
	})
	if err != nil {
		return types.Order{}, err
	}
	return updated, nil
}

// GetByID loads one order by id along with its actively assigned rider id (if
// any). It returns ErrOrderNotFound when no row exists.
//
// Only ACTIVE assignments populate AssignedRiderID; REVOKED and COMPLETED
// assignments leave it nil. Post-DELIVERED rider read access is tracked in T14
// (docs/PLAN.md §13).
func (s *Store) GetByID(ctx context.Context, id string) (types.Order, error) {
	const query = `SELECT
		o.id, o.city_id, o.restaurant_id, o.customer_id, o.idempotency_key,
		o.request_hash, o.status, o.cancel_reason, o.total, o.delivery_lat, o.delivery_lng,
		o.payment_due_at, o.fencing_token, o.active_assignment_id, a.rider_id, o.placed_at,
		o.accepted_at, o.ready_at, o.picked_up_at, o.delivered_at, o.cancelled_at,
		o.created_at, o.updated_at
		FROM orders o
		LEFT JOIN assignments a
		  ON a.id = o.active_assignment_id
		 AND a.order_id = o.id
		 AND a.status = 'ACTIVE'
		WHERE o.id = $1`

	order, err := scanOrderWithRider(s.pool.QueryRow(ctx, query, id))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return types.Order{}, fmt.Errorf("%w: %s", ErrOrderNotFound, id)
		}
		return types.Order{}, fmt.Errorf("orders: get order %s: %w", id, err)
	}
	return order, nil
}

// scanOrderWithRider reads one orders row joined with optional a.rider_id.
func scanOrderWithRider(row pgx.Row) (types.Order, error) {
	var (
		o             types.Order
		status        string
		cancelReason  *string
		activeAssign  *string
		assignedRider *string
		acceptedAt    *time.Time
		readyAt       *time.Time
		pickedUpAt    *time.Time
		deliveredAt   *time.Time
		cancelledAt   *time.Time
	)

	if err := row.Scan(
		&o.ID,
		&o.CityID,
		&o.RestaurantID,
		&o.CustomerID,
		&o.IdempotencyKey,
		&o.RequestHash,
		&status,
		&cancelReason,
		&o.Total,
		&o.DeliveryLat,
		&o.DeliveryLng,
		&o.PaymentDueAt,
		&o.FencingToken,
		&activeAssign,
		&assignedRider,
		&o.PlacedAt,
		&acceptedAt,
		&readyAt,
		&pickedUpAt,
		&deliveredAt,
		&cancelledAt,
		&o.CreatedAt,
		&o.UpdatedAt,
	); err != nil {
		return types.Order{}, err
	}

	o.Status = types.OrderStatus(status)
	if cancelReason != nil {
		r := types.CancelReason(*cancelReason)
		o.CancelReason = &r
	}
	o.ActiveAssignmentID = activeAssign
	o.AssignedRiderID = assignedRider
	o.AcceptedAt = acceptedAt
	o.ReadyAt = readyAt
	o.PickedUpAt = pickedUpAt
	o.DeliveredAt = deliveredAt
	o.CancelledAt = cancelledAt
	return o, nil
}

// scanOrder reads one orders row in orderColumns order.
func scanOrder(row pgx.Row) (types.Order, error) {
	var (
		o            types.Order
		status       string
		cancelReason *string
		activeAssign *string
		acceptedAt   *time.Time
		readyAt      *time.Time
		pickedUpAt   *time.Time
		deliveredAt  *time.Time
		cancelledAt  *time.Time
	)

	if err := row.Scan(
		&o.ID,
		&o.CityID,
		&o.RestaurantID,
		&o.CustomerID,
		&o.IdempotencyKey,
		&o.RequestHash,
		&status,
		&cancelReason,
		&o.Total,
		&o.DeliveryLat,
		&o.DeliveryLng,
		&o.PaymentDueAt,
		&o.FencingToken,
		&activeAssign,
		&o.PlacedAt,
		&acceptedAt,
		&readyAt,
		&pickedUpAt,
		&deliveredAt,
		&cancelledAt,
		&o.CreatedAt,
		&o.UpdatedAt,
	); err != nil {
		return types.Order{}, err
	}

	o.Status = types.OrderStatus(status)
	if cancelReason != nil {
		r := types.CancelReason(*cancelReason)
		o.CancelReason = &r
	}
	if activeAssign != nil {
		o.ActiveAssignmentID = activeAssign
	}
	o.AcceptedAt = acceptedAt
	o.ReadyAt = readyAt
	o.PickedUpAt = pickedUpAt
	o.DeliveredAt = deliveredAt
	o.CancelledAt = cancelledAt
	return o, nil
}
