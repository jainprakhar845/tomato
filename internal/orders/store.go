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

// GetByID loads one order by id. It returns ErrOrderNotFound when no row
// exists.
func (s *Store) GetByID(ctx context.Context, id string) (types.Order, error) {
	const query = `SELECT ` + orderColumns + ` FROM orders WHERE id = $1`

	order, err := scanOrder(s.pool.QueryRow(ctx, query, id))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return types.Order{}, fmt.Errorf("%w: %s", ErrOrderNotFound, id)
		}
		return types.Order{}, fmt.Errorf("orders: get order %s: %w", id, err)
	}
	return order, nil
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
