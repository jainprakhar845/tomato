package payments

import (
	"context"
	"errors"
	"fmt"
	"log"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/jainprakhar845/tomato/internal/platform/clock"
	"github.com/jainprakhar845/tomato/internal/tracking"
	"github.com/jainprakhar845/tomato/internal/types"
)

const (
	maxPaymentAmount = 9999999999.99 // Postgres NUMERIC(12,2) limit
	publishTimeout   = 2 * time.Second
)

// WebhookEvent is the parsed, HTTP-independent representation of a payment
// webhook payload.
type WebhookEvent struct {
	ID      string
	Type    string
	OrderID string
	Amount  *float64
	// RawAmount, when non-empty, preserves the exact decimal literal from JSON
	// so Postgres NUMERIC comparison avoids float rounding surprises.
	RawAmount string
}

type paymentStore interface {
	ApplyWebhookEvent(ctx context.Context, params ApplyEventParams) (string, error)
}

// Service verifies payment webhook signatures and applies verified events.
type Service struct {
	store     paymentStore
	publisher tracking.Publisher
	secret    string
	tolerance time.Duration
	clock     clock.Clock
}

// WithPublisher configures the post-commit tracking event publisher.
func (s *Service) WithPublisher(p tracking.Publisher) *Service {
	s.publisher = p
	return s
}

// NewService returns a Service backed by store and secret.
func NewService(store paymentStore, secret string) *Service {
	return &Service{
		store:     store,
		secret:    secret,
		tolerance: DefaultWebhookTolerance,
		clock:     clock.System{},
	}
}

// WithTolerance configures the allowed signature timestamp skew. Negative
// durations are ignored.
func (s *Service) WithTolerance(d time.Duration) *Service {
	if d >= 0 {
		s.tolerance = d
	}
	return s
}

// WithClock configures the clock used when checking signature timestamps.
func (s *Service) WithClock(clk clock.Clock) *Service {
	if clk != nil {
		s.clock = clk
	}
	return s
}

// Verify checks header against rawBody using the configured secret, clock, and
// tolerance.
func (s *Service) Verify(header string, rawBody []byte) error {
	if s == nil {
		return errors.New("payments: service is not configured")
	}
	return VerifySignature(s.secret, header, rawBody, s.clock.Now(), s.tolerance)
}

// ProcessWebhook validates event fields and delegates persistence to the store.
// After commit, it publishes a tracking status event for APPLIED (ACCEPTED)
// and PAYMENT_FAILED (CANCELLED with cancel_reason PAYMENT_FAILED) only.
func (s *Service) ProcessWebhook(ctx context.Context, event WebhookEvent) (string, error) {
	if s == nil || s.store == nil {
		return "", errors.New("payments: service is not configured")
	}

	eventID := strings.TrimSpace(event.ID)
	eventType := strings.TrimSpace(event.Type)
	orderID := strings.TrimSpace(event.OrderID)
	if eventID == "" {
		return "", fmt.Errorf("%w: id is required", ErrValidation)
	}
	if eventType == "" {
		return "", fmt.Errorf("%w: type is required", ErrValidation)
	}

	var (
		amountText string
		err        error
	)
	switch eventType {
	case EventPaymentSucceeded:
		if orderID == "" {
			return "", fmt.Errorf("%w: data.order_id is required", ErrValidation)
		}
		amountText, err = validateAndFormatAmount(event.Amount, event.RawAmount)
		if err != nil {
			return "", err
		}
	case EventPaymentFailed:
		if orderID == "" {
			return "", fmt.Errorf("%w: data.order_id is required", ErrValidation)
		}
	}

	outcome, err := s.store.ApplyWebhookEvent(ctx, ApplyEventParams{
		EventID:    eventID,
		EventType:  eventType,
		OrderID:    orderID,
		AmountText: amountText,
	})
	if err != nil {
		return "", err
	}

	switch outcome {
	case OutcomeApplied:
		s.publishStatus(ctx, orderID, types.StatusAccepted, nil)
	case OutcomePaymentFailed:
		reason := string(types.CancelPaymentFailed)
		s.publishStatus(ctx, orderID, types.StatusCancelled, &reason)
	}
	return outcome, nil
}

func (s *Service) publishStatus(ctx context.Context, orderID string, status types.OrderStatus, cancelReason *string) {
	if s.publisher == nil {
		return
	}
	ev, evErr := tracking.NewStatusEvent(tracking.StatusPayload{
		OrderID:      orderID,
		Status:       string(status),
		CancelReason: cancelReason,
		At:           s.clock.Now().UTC(),
	})
	if evErr != nil {
		log.Printf("payments: build %s status event for order %s: %v", status, orderID, evErr)
		return
	}
	pubCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), publishTimeout)
	defer cancel()
	if pubErr := s.publisher.PublishEvent(pubCtx, orderID, ev); pubErr != nil {
		log.Printf("payments: publish %s status event for order %s: %v", status, orderID, pubErr)
	}
}

func validateAndFormatAmount(amount *float64, rawAmount string) (string, error) {
	if raw := strings.TrimSpace(rawAmount); raw != "" {
		val, err := strconv.ParseFloat(raw, 64)
		if err != nil || math.IsNaN(val) || math.IsInf(val, 0) || val < 0 || val > maxPaymentAmount {
			return "", fmt.Errorf("%w: data.amount must be a finite non-negative amount", ErrValidation)
		}
		return raw, nil
	}
	if amount == nil {
		return "", fmt.Errorf("%w: data.amount is required", ErrValidation)
	}
	val := *amount
	if math.IsNaN(val) || math.IsInf(val, 0) || val < 0 || val > maxPaymentAmount {
		return "", fmt.Errorf("%w: data.amount must be a finite non-negative amount", ErrValidation)
	}
	return strconv.FormatFloat(val, 'f', -1, 64), nil
}
