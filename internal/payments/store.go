package payments

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/jainprakhar845/tomato/internal/orders"
	"github.com/jainprakhar845/tomato/internal/platform/postgres"
	"github.com/jainprakhar845/tomato/internal/types"
)

// Webhook outcome strings returned in {"received":true,"outcome":"..."} (PLAN §9).
const (
	OutcomeApplied   = "APPLIED"
	OutcomeDuplicate = "DUPLICATE"
)

// Event type strings.
const (
	EventPaymentSucceeded = "payment.succeeded"
)

// Processing errors returned by T11.
//
// In T11, genuinely new (non-duplicate) events that are not payment.succeeded
// on a PLACED order are rejected without persisting ILLEGAL_STATE,
// ORPHAN_ORDER, or UNSUPPORTED_TYPE. T21 replaces these with persisted 200
// outcomes and adds payment.failed cancellation.
var (
	ErrValidation      = errors.New("invalid webhook event")
	ErrOrderNotFound   = errors.New("order not found")
	ErrIllegalState    = errors.New("order is not in PLACED state")
	ErrUnsupportedType = errors.New("unsupported webhook event type")
)

var errDuplicateEvent = errors.New("duplicate webhook event")

// ApplySucceededParams holds the validated fields of a payment.succeeded event.
type ApplySucceededParams struct {
	EventID    string
	EventType  string
	OrderID    string
	AmountText string
}

// Store persists payment webhook events, payments, order acceptance, and
// restaurant outbox notifications in Postgres.
type Store struct {
	pool   *pgxpool.Pool
	orders *orders.Store
}

// NewStore returns a Store backed by pool and orderStore.
func NewStore(pool *pgxpool.Pool, orderStore *orders.Store) *Store {
	return &Store{pool: pool, orders: orderStore}
}

// ApplyPaymentSucceeded processes a verified webhook event in one transaction
// following the global lock order (order row locked FOR UPDATE first):
//
//  1. Lock the order row (FOR UPDATE).
//  2. Insert the webhook_events row. A unique violation (23505) means another
//     delivery of the same event already committed: roll back, increment
//     duplicate_count in a separate transaction, and return OutcomeDuplicate.
//     Inserting before rejecting a non-PLACED order ensures concurrent
//     replays (R4) always report DUPLICATE after the winner moves the order to
//     ACCEPTED.
//  3. Reject unsupported event types and non-PLACED orders (rolled back until
//     T21 persists UNSUPPORTED_TYPE / ILLEGAL_STATE / payment.failed).
//  4. Insert payments with exact NUMERIC(12,2) amount_matches (A7).
//  5. Transition orders PLACED -> ACCEPTED via orders.Store.TransitionStatusTx.
//  6. Insert RESTAURANT_ORDER_RECEIVED into notifications_outbox (A1).
func (s *Store) ApplyPaymentSucceeded(ctx context.Context, params ApplySucceededParams) (string, error) {
	if s == nil || s.pool == nil || s.orders == nil {
		return "", errors.New("payments: store is not configured")
	}

	err := postgres.RunInTx(ctx, s.pool, func(tx pgx.Tx) error {
		var (
			restaurantID string
			status       string
			orderTotal   string
		)
		if err := tx.QueryRow(ctx, `
SELECT restaurant_id, status, total::text
FROM orders
WHERE id = $1
FOR UPDATE`, params.OrderID).Scan(&restaurantID, &status, &orderTotal); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return fmt.Errorf("%w: %s", ErrOrderNotFound, params.OrderID)
			}
			return fmt.Errorf("payments: lock order %s: %w", params.OrderID, err)
		}

		if _, err := tx.Exec(ctx, `
INSERT INTO webhook_events (event_id, type, order_id, outcome)
VALUES ($1, $2, $3, $4)`,
			params.EventID,
			params.EventType,
			params.OrderID,
			OutcomeApplied,
		); err != nil {
			var pgErr *pgconn.PgError
			if errors.As(err, &pgErr) && pgErr.Code == "23505" {
				return errDuplicateEvent
			}
			return fmt.Errorf("payments: insert webhook event %s: %w", params.EventID, err)
		}

		if params.EventType != EventPaymentSucceeded {
			return fmt.Errorf("%w: %s", ErrUnsupportedType, params.EventType)
		}
		if status != string(types.StatusPlaced) {
			return fmt.Errorf("%w: order %s is %s", ErrIllegalState, params.OrderID, status)
		}

		// OUT-OF-BRIEF: A7 (record amount_matches without blocking acceptance; see docs/ambiguous-not-focused.md).
		if _, err := tx.Exec(ctx, `
INSERT INTO payments (event_id, order_id, amount, amount_matches)
VALUES ($1, $2, $3::numeric, ($3::numeric = $4::numeric))`,
			params.EventID,
			params.OrderID,
			params.AmountText,
			orderTotal,
		); err != nil {
			return fmt.Errorf("payments: insert payment %s: %w", params.EventID, err)
		}

		if _, err := s.orders.TransitionStatusTx(ctx, tx, orders.TransitionParams{
			OrderID: params.OrderID,
			From:    types.StatusPlaced,
			To:      types.StatusAccepted,
		}); err != nil {
			return fmt.Errorf("payments: accept order %s: %w", params.OrderID, err)
		}

		// OUT-OF-BRIEF: A1 (notify restaurant on ACCEPTED via outbox; see docs/ambiguous-not-focused.md).
		payload, err := json.Marshal(struct {
			OrderID string `json:"order_id"`
			EventID string `json:"event_id"`
		}{
			OrderID: params.OrderID,
			EventID: params.EventID,
		})
		if err != nil {
			return fmt.Errorf("payments: marshal outbox payload: %w", err)
		}
		if _, err := tx.Exec(ctx, `
INSERT INTO notifications_outbox (recipient_type, recipient_id, type, payload)
VALUES ('restaurant', $1, 'RESTAURANT_ORDER_RECEIVED', $2::jsonb)`,
			restaurantID,
			string(payload),
		); err != nil {
			return fmt.Errorf("payments: insert outbox row for order %s: %w", params.OrderID, err)
		}

		return nil
	})
	if errors.Is(err, errDuplicateEvent) {
		if dupErr := s.incrementDuplicateCount(ctx, params.EventID); dupErr != nil {
			return "", dupErr
		}
		return OutcomeDuplicate, nil
	}
	if err != nil {
		return "", err
	}
	return OutcomeApplied, nil
}

func (s *Store) incrementDuplicateCount(ctx context.Context, eventID string) error {
	return postgres.RunInTx(ctx, s.pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `
UPDATE webhook_events
SET duplicate_count = duplicate_count + 1
WHERE event_id = $1`, eventID); err != nil {
			return fmt.Errorf("payments: increment duplicate_count for %s: %w", eventID, err)
		}
		return nil
	})
}
