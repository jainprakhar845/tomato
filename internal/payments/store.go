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
	OutcomeApplied         = "APPLIED"
	OutcomePaymentFailed   = "PAYMENT_FAILED"
	OutcomeOrphanOrder     = "ORPHAN_ORDER"
	OutcomeIllegalState    = "ILLEGAL_STATE"
	OutcomeUnsupportedType = "UNSUPPORTED_TYPE"
	OutcomeDuplicate       = "DUPLICATE"
)

// Event type strings.
const (
	EventPaymentSucceeded = "payment.succeeded"
	EventPaymentFailed    = "payment.failed"
)

// Processing errors returned by the payments package.
var (
	ErrValidation = errors.New("invalid webhook event")
)

var errDuplicateEvent = errors.New("duplicate webhook event")

// ApplyEventParams holds the validated fields of a verified webhook event.
type ApplyEventParams struct {
	EventID    string
	EventType  string
	OrderID    string
	AmountText string
}

// Store persists payment webhook events, payments, order transitions, and
// restaurant outbox notifications in Postgres.
type Store struct {
	pool   *pgxpool.Pool
	orders *orders.Store
}

// NewStore returns a Store backed by pool and orderStore.
func NewStore(pool *pgxpool.Pool, orderStore *orders.Store) *Store {
	return &Store{pool: pool, orders: orderStore}
}

// ApplyWebhookEvent processes a verified webhook event in one transaction
// following the global lock order (order row locked FOR UPDATE first):
//
//  1. For payment.succeeded and payment.failed, lock the order row (FOR UPDATE)
//     if it exists. Unsupported event types skip locking orders so events with
//     missing or non-UUID order_id are always recorded as UNSUPPORTED_TYPE.
//  2. Decide the outcome from the event type and order state.
//  3. Insert the webhook_events row with that outcome (storing NULL when
//     order_id is empty). A unique violation (23505) means another delivery of
//     the same event already committed: roll back, increment duplicate_count in
//     a separate transaction, and return OutcomeDuplicate.
//  4. Apply the state change for APPLIED or PAYMENT_FAILED only; no-op
//     outcomes (ORPHAN_ORDER, ILLEGAL_STATE, UNSUPPORTED_TYPE) make no other
//     writes.
//
// OUT-OF-BRIEF: A1 (RESTAURANT_ORDER_RECEIVED outbox on ACCEPTED),
// A3 (payment.failed cancellation and recorded non-applied outcomes),
// A7 (amount_matches comparison without blocking acceptance).
// AMBIGUITY: A10 (payment.failed uses CANCELLED with cancel_reason PAYMENT_FAILED).
func (s *Store) ApplyWebhookEvent(ctx context.Context, params ApplyEventParams) (string, error) {
	if s == nil || s.pool == nil || s.orders == nil {
		return "", errors.New("payments: store is not configured")
	}

	var outcome string
	err := postgres.RunInTx(ctx, s.pool, func(tx pgx.Tx) error {
		var (
			restaurantID string
			status       string
			orderTotal   string
		)

		switch params.EventType {
		case EventPaymentSucceeded, EventPaymentFailed:
			err := tx.QueryRow(ctx, `
SELECT restaurant_id, status, total::text
FROM orders
WHERE id = $1
FOR UPDATE`, params.OrderID).Scan(&restaurantID, &status, &orderTotal)
			switch {
			case errors.Is(err, pgx.ErrNoRows):
				outcome = OutcomeOrphanOrder
			case err != nil:
				return fmt.Errorf("payments: lock order %s: %w", params.OrderID, err)
			case status != string(types.StatusPlaced):
				outcome = OutcomeIllegalState
			case params.EventType == EventPaymentSucceeded:
				outcome = OutcomeApplied
			default:
				outcome = OutcomePaymentFailed
			}
		default:
			outcome = OutcomeUnsupportedType
		}

		if _, err := tx.Exec(ctx, `
INSERT INTO webhook_events (event_id, type, order_id, outcome)
VALUES ($1, $2, NULLIF($3, ''), $4)`,
			params.EventID,
			params.EventType,
			params.OrderID,
			outcome,
		); err != nil {
			var pgErr *pgconn.PgError
			if errors.As(err, &pgErr) && pgErr.Code == "23505" {
				return errDuplicateEvent
			}
			return fmt.Errorf("payments: insert webhook event %s: %w", params.EventID, err)
		}

		switch outcome {
		case OutcomeApplied:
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

		case OutcomePaymentFailed:
			// OUT-OF-BRIEF: A3 (payment.failed cancels PLACED orders with no compensation).
			// AMBIGUITY: A10 (uses CANCELLED with cancel_reason PAYMENT_FAILED).
			tr, ok := orders.FindTransition(types.StatusPlaced, types.StatusCancelled, orders.ActorSystem, orders.TriggerPaymentFailed)
			if !ok {
				return fmt.Errorf("payments: missing transition for %s", orders.TriggerPaymentFailed)
			}
			if _, err := s.orders.TransitionStatusTx(ctx, tx, orders.TransitionParams{
				OrderID:      params.OrderID,
				From:         tr.From,
				To:           tr.To,
				CancelReason: tr.CancelReason,
			}); err != nil {
				return fmt.Errorf("payments: cancel order %s on payment failure: %w", params.OrderID, err)
			}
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
	return outcome, nil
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
