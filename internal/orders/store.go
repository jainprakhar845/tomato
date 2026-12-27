// Package orders contains the order service (state machine and workflows) and
// the Postgres store for the orders tables.
package orders

import (
	"context"
	"encoding/json"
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

// RiderTransitionParams holds validated arguments for Store.RiderTransition.
type RiderTransitionParams struct {
	OrderID     string
	From        types.OrderStatus
	To          types.OrderStatus
	RiderID     string
	RiderCityID string
}

// RiderTransition applies a rider status change (READY -> PICKED_UP or
// PICKED_UP -> DELIVERED) in one transaction following the §4.4 ownership
// fence and global lock order (order -> assignment; docs/PLAN.md §8.1).
//
// Caller identity (rider id in city) is checked first, matching T09 and T12.
// The assignment fence is checked before the source status so an unassigned
// rider gets ErrRiderNotAssigned (409) without learning the order's status.
// On DELIVERED, the active assignment becomes COMPLETED in the same
// transaction, keeping orders.active_assignment_id pointing at it.
func (s *Store) RiderTransition(ctx context.Context, params RiderTransitionParams) (types.Order, error) {
	validPair := (params.From == types.StatusReady && params.To == types.StatusPickedUp) ||
		(params.From == types.StatusPickedUp && params.To == types.StatusDelivered)
	if !validPair {
		return types.Order{}, fmt.Errorf("%w: unsupported rider transition %s -> %s", ErrIllegalTransition, params.From, params.To)
	}

	var updated types.Order
	err := postgres.RunInTx(ctx, s.pool, func(tx pgx.Tx) error {
		var callerExists bool
		if err := tx.QueryRow(ctx, `
SELECT EXISTS (SELECT 1 FROM riders WHERE id = $1 AND city_id = $2)`,
			params.RiderID, params.RiderCityID).Scan(&callerExists); err != nil {
			return fmt.Errorf("orders: verify rider %s in city %s: %w", params.RiderID, params.RiderCityID, err)
		}
		if !callerExists {
			return fmt.Errorf("%w: rider %s in city %s", ErrRiderNotFound, params.RiderID, params.RiderCityID)
		}

		// 1. Lock the order row first (global lock order: order -> offer -> rider -> assignment).
		var (
			orderCityID        string
			currentStatus      string
			activeAssignmentID *string
		)
		if err := tx.QueryRow(ctx, `
SELECT city_id, status, active_assignment_id
FROM orders
WHERE id = $1
FOR UPDATE`, params.OrderID).Scan(&orderCityID, &currentStatus, &activeAssignmentID); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return fmt.Errorf("%w: %s", ErrOrderNotFound, params.OrderID)
			}
			return fmt.Errorf("orders: lock order %s: %w", params.OrderID, err)
		}
		if orderCityID != params.RiderCityID {
			return fmt.Errorf("%w: rider %s is not in order %s city", ErrRiderNotAssigned, params.RiderID, params.OrderID)
		}

		// 2. Lock and read the assignment named by orders.active_assignment_id.
		if activeAssignmentID == nil {
			return fmt.Errorf("%w: order %s has no active assignment", ErrRiderNotAssigned, params.OrderID)
		}
		var (
			assignOrderID string
			assignRiderID string
			assignStatus  string
		)
		if err := tx.QueryRow(ctx, `
SELECT order_id, rider_id, status
FROM assignments
WHERE id = $1
FOR UPDATE`, *activeAssignmentID).Scan(&assignOrderID, &assignRiderID, &assignStatus); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return fmt.Errorf("%w: order %s assignment %s not found", ErrRiderNotAssigned, params.OrderID, *activeAssignmentID)
			}
			return fmt.Errorf("orders: lock assignment %s for order %s: %w", *activeAssignmentID, params.OrderID, err)
		}

		// 3. Require matching order, matching rider, ACTIVE assignment, and expected source status.
		// If this exact rider already completed this DELIVERED order, report
		// ErrIllegalTransition rather than ErrRiderNotAssigned so duplicate
		// DELIVERED retries match duplicate PICKED_UP retries.
		if assignOrderID == params.OrderID &&
			assignRiderID == params.RiderID &&
			assignStatus == string(types.AssignmentCompleted) &&
			currentStatus == string(types.StatusDelivered) {
			return fmt.Errorf("%w: cannot transition order %s from %s to %s", ErrIllegalTransition, params.OrderID, currentStatus, params.To)
		}
		if assignOrderID != params.OrderID || assignRiderID != params.RiderID || assignStatus != string(types.AssignmentActive) {
			return fmt.Errorf("%w: rider %s is not actively assigned to order %s", ErrRiderNotAssigned, params.RiderID, params.OrderID)
		}
		if currentStatus != string(params.From) {
			return fmt.Errorf("%w: cannot transition order %s from %s to %s", ErrIllegalTransition, params.OrderID, currentStatus, params.To)
		}

		// 4. Conditional order update fenced by id, source status, and active_assignment_id.
		var updateQuery string
		switch params.To {
		case types.StatusPickedUp:
			updateQuery = `UPDATE orders
SET status = $1, picked_up_at = now(), updated_at = now()
WHERE id = $2 AND status = $3 AND active_assignment_id = $4
RETURNING ` + orderColumns
		case types.StatusDelivered:
			updateQuery = `UPDATE orders
SET status = $1, delivered_at = now(), updated_at = now()
WHERE id = $2 AND status = $3 AND active_assignment_id = $4
RETURNING ` + orderColumns
		}

		order, err := scanOrder(tx.QueryRow(ctx, updateQuery,
			string(params.To),
			params.OrderID,
			string(params.From),
			*activeAssignmentID,
		))
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return fmt.Errorf("%w: order %s transition %s -> %s failed fence", ErrIllegalTransition, params.OrderID, params.From, params.To)
			}
			return fmt.Errorf("orders: rider transition order %s (%s -> %s): %w", params.OrderID, params.From, params.To, err)
		}

		if params.To == types.StatusDelivered {
			tag, err := tx.Exec(ctx, `
UPDATE assignments
SET status = 'COMPLETED', ended_at = now()
WHERE id = $1 AND order_id = $2 AND rider_id = $3 AND status = 'ACTIVE'`,
				*activeAssignmentID, params.OrderID, params.RiderID)
			if err != nil {
				return fmt.Errorf("orders: complete assignment %s for order %s: %w", *activeAssignmentID, params.OrderID, err)
			}
			if tag.RowsAffected() != 1 {
				return fmt.Errorf("%w: assignment %s could not be completed", ErrRiderNotAssigned, *activeAssignmentID)
			}
		} else {
			riderID := params.RiderID
			order.AssignedRiderID = &riderID
		}

		updated = order
		return nil
	})
	if err != nil {
		return types.Order{}, err
	}
	return updated, nil
}

// CancelOrderParams holds validated arguments for Store.CancelOrder.
type CancelOrderParams struct {
	OrderID string
	Actor   ActorKind
	ActorID string
}

// RevokedAssignment captures the assignment revoked during CancelOrder so the
// service can publish the assignment event and clear Redis tracking keys after
// commit (PLAN §10).
type RevokedAssignment struct {
	ID           string
	RiderID      string
	FencingToken int64
}

// CancelOrderResult holds the cancelled order and any active assignment that
// was revoked in the same transaction.
type CancelOrderResult struct {
	Order             types.Order
	RevokedAssignment *RevokedAssignment
}

// CancelOrder cancels an order in one transaction following the global lock
// order (order -> offer -> assignment; docs/PLAN.md §8.1, §8.6) and applies the
// compensation effects from §4.2.
//
// AMBIGUITY: A12 (admin cancellation; see docs/ambiguous-not-focused.md).
// OUT-OF-BRIEF: A2 (cancellation compensation outbox; see docs/ambiguous-not-focused.md).
func (s *Store) CancelOrder(ctx context.Context, params CancelOrderParams) (types.Order, error) {
	res, err := s.CancelOrderWithDetails(ctx, params)
	if err != nil {
		return types.Order{}, err
	}
	return res.Order, nil
}

// CancelOrderWithDetails cancels an order in one transaction following the
// global lock order (order -> offer -> assignment; docs/PLAN.md §8.1, §8.6) and
// returns any assignment revoked in the same transaction:
//
//   - PLACED: order becomes CANCELLED with CUSTOMER_REQUEST; no outbox rows.
//   - ACCEPTED: order becomes CANCELLED; writes RESTAURANT_ORDER_CANCELLED and
//     CUSTOMER_REFUND_REQUESTED outbox rows.
//   - READY: as ACCEPTED, plus revokes any OFFERED offer (ORDER_CANCELLED) and
//     any ACTIVE assignment (writing RIDER_ORDER_REVOKED when assigned).
//   - PICKED_UP: as ACCEPTED, plus revokes the ACTIVE assignment and writes
//     RIDER_ORDER_REVOKED.
//
// Ownership for ActorCustomer is checked before status so another customer
// receives ErrForbidden without learning the order's state.
//
// AMBIGUITY: A12 (admin cancellation; see docs/ambiguous-not-focused.md).
// OUT-OF-BRIEF: A2 (cancellation compensation outbox; see docs/ambiguous-not-focused.md).
func (s *Store) CancelOrderWithDetails(ctx context.Context, params CancelOrderParams) (CancelOrderResult, error) {
	var trigger Trigger
	switch params.Actor {
	case ActorCustomer:
		trigger = TriggerCustomerCancel
	case ActorAdmin:
		trigger = TriggerAdminCancel
	default:
		return CancelOrderResult{}, ErrForbidden
	}

	var result CancelOrderResult
	err := postgres.RunInTx(ctx, s.pool, func(tx pgx.Tx) error {
		// 1. Lock the order row first (global lock order: order -> offer -> assignment).
		var (
			restaurantID  string
			customerID    string
			currentStatus string
			orderTotal    string
		)
		if err := tx.QueryRow(ctx, `
SELECT restaurant_id, customer_id, status, total::text
FROM orders
WHERE id = $1
FOR UPDATE`, params.OrderID).Scan(&restaurantID, &customerID, &currentStatus, &orderTotal); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return fmt.Errorf("%w: %s", ErrOrderNotFound, params.OrderID)
			}
			return fmt.Errorf("orders: lock order %s: %w", params.OrderID, err)
		}

		if params.Actor == ActorCustomer && customerID != params.ActorID {
			return ErrForbidden
		}

		fromStatus := types.OrderStatus(currentStatus)
		tr, ok := FindTransition(fromStatus, types.StatusCancelled, params.Actor, trigger)
		if !ok {
			return fmt.Errorf("%w: cannot cancel order %s in status %s as %s", ErrIllegalTransition, params.OrderID, currentStatus, params.Actor)
		}

		// Conditional order update to CANCELLED; clears active_assignment_id so
		// any later rider write fails the assignment-join fence.
		order, err := scanOrder(tx.QueryRow(ctx, `
UPDATE orders
SET status = $1,
    cancel_reason = $2,
    cancelled_at = now(),
    active_assignment_id = NULL,
    updated_at = now()
WHERE id = $3 AND status = $4
RETURNING `+orderColumns,
			string(types.StatusCancelled),
			string(tr.CancelReason),
			params.OrderID,
			currentStatus,
		))
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return fmt.Errorf("%w: cannot cancel order %s from %s", ErrIllegalTransition, params.OrderID, currentStatus)
			}
			return fmt.Errorf("orders: cancel order %s: %w", params.OrderID, err)
		}

		// 2. Lock and revoke any active offer (order -> offer).
		var offerID string
		err = tx.QueryRow(ctx, `
SELECT id FROM offers
WHERE order_id = $1 AND status = 'OFFERED'
FOR UPDATE`, params.OrderID).Scan(&offerID)
		switch {
		case err == nil:
			tag, updErr := tx.Exec(ctx, `
UPDATE offers
SET status = 'REVOKED', revoke_reason = $1, ended_at = now()
WHERE id = $2 AND status = 'OFFERED'`, string(types.RevokeOrderCancelled), offerID)
			if updErr != nil {
				return fmt.Errorf("orders: revoke offer %s for cancelled order %s: %w", offerID, params.OrderID, updErr)
			}
			if tag.RowsAffected() != 1 {
				return fmt.Errorf("orders: revoke offer %s affected %d rows, want 1", offerID, tag.RowsAffected())
			}
		case errors.Is(err, pgx.ErrNoRows):
		default:
			return fmt.Errorf("orders: lock active offer for order %s: %w", params.OrderID, err)
		}

		// 3. Lock and revoke any active assignment (order -> offer -> assignment).
		var (
			revokedAssignment  *RevokedAssignment
			assignID           string
			assignRiderID      string
			assignFencingToken int64
		)
		err = tx.QueryRow(ctx, `
SELECT id, rider_id, fencing_token
FROM assignments
WHERE order_id = $1 AND status = 'ACTIVE'
FOR UPDATE`, params.OrderID).Scan(&assignID, &assignRiderID, &assignFencingToken)
		switch {
		case err == nil:
			tag, updErr := tx.Exec(ctx, `
UPDATE assignments
SET status = 'REVOKED', ended_at = now()
WHERE id = $1 AND status = 'ACTIVE'`, assignID)
			if updErr != nil {
				return fmt.Errorf("orders: revoke assignment %s for cancelled order %s: %w", assignID, params.OrderID, updErr)
			}
			if tag.RowsAffected() != 1 {
				return fmt.Errorf("orders: revoke assignment %s affected %d rows, want 1", assignID, tag.RowsAffected())
			}
			revokedAssignment = &RevokedAssignment{
				ID:           assignID,
				RiderID:      assignRiderID,
				FencingToken: assignFencingToken,
			}
		case errors.Is(err, pgx.ErrNoRows):
		default:
			return fmt.Errorf("orders: lock active assignment for order %s: %w", params.OrderID, err)
		}

		// 4. Write compensation outbox rows per §4.2. PLACED cancels have no
		// compensation because the restaurant was never engaged and no payment
		// was confirmed.
		//
		// OUT-OF-BRIEF: A2 (cancellation compensation outbox; see docs/ambiguous-not-focused.md).
		if fromStatus != types.StatusPlaced {
			if err := insertOutbox(ctx, tx, "restaurant", restaurantID, "RESTAURANT_ORDER_CANCELLED", struct {
				OrderID      string `json:"order_id"`
				CancelReason string `json:"cancel_reason"`
			}{
				OrderID:      params.OrderID,
				CancelReason: string(tr.CancelReason),
			}); err != nil {
				return err
			}

			if err := insertOutbox(ctx, tx, "customer", customerID, "CUSTOMER_REFUND_REQUESTED", struct {
				OrderID      string `json:"order_id"`
				CancelReason string `json:"cancel_reason"`
				Amount       string `json:"amount"`
			}{
				OrderID:      params.OrderID,
				CancelReason: string(tr.CancelReason),
				Amount:       orderTotal,
			}); err != nil {
				return err
			}

			if revokedAssignment != nil {
				if err := insertOutbox(ctx, tx, "rider", revokedAssignment.RiderID, "RIDER_ORDER_REVOKED", struct {
					OrderID      string `json:"order_id"`
					AssignmentID string `json:"assignment_id"`
					FencingToken int64  `json:"fencing_token"`
					CancelReason string `json:"cancel_reason"`
				}{
					OrderID:      params.OrderID,
					AssignmentID: revokedAssignment.ID,
					FencingToken: revokedAssignment.FencingToken,
					CancelReason: string(tr.CancelReason),
				}); err != nil {
					return err
				}
			}
		}

		result = CancelOrderResult{
			Order:             order,
			RevokedAssignment: revokedAssignment,
		}
		return nil
	})
	if err != nil {
		return CancelOrderResult{}, err
	}
	return result, nil
}

func insertOutbox(ctx context.Context, tx pgx.Tx, recipientType, recipientID, eventType string, payload any) error {
	raw, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("orders: marshal %s outbox payload: %w", eventType, err)
	}
	if _, err := tx.Exec(ctx, `
INSERT INTO notifications_outbox (recipient_type, recipient_id, type, payload)
VALUES ($1, $2, $3, $4::jsonb)`,
		recipientType, recipientID, eventType, string(raw)); err != nil {
		return fmt.Errorf("orders: insert %s outbox row: %w", eventType, err)
	}
	return nil
}

// GetByID loads one order by id along with its actively assigned rider id (if
// any). It returns ErrOrderNotFound when no row exists.
//
// Only ACTIVE assignments populate AssignedRiderID; REVOKED and COMPLETED
// assignments leave it nil. T14 explicitly keeps this ACTIVE-only join so a
// rider loses read access (403) once an order is DELIVERED.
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
