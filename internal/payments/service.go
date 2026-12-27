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
	ApplyPaymentSucceeded(ctx context.Context, params ApplySucceededParams) (string, error)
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
//
// In T11, only payment.succeeded on a PLACED order (plus duplicate event_id
// detection) is persisted. Unsupported types, missing orders, and non-PLACED
// orders return errors until T21 adds their persisted 200 outcomes and
// payment.failed handling.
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
	if eventType != EventPaymentSucceeded {
		return "", fmt.Errorf("%w: %s", ErrUnsupportedType, eventType)
	}
	if orderID == "" {
		return "", fmt.Errorf("%w: data.order_id is required", ErrValidation)
	}

	amountText, err := validateAndFormatAmount(event.Amount, event.RawAmount)
	if err != nil {
		return "", err
	}

	outcome, err := s.store.ApplyPaymentSucceeded(ctx, ApplySucceededParams{
		EventID:    eventID,
		EventType:  eventType,
		OrderID:    orderID,
		AmountText: amountText,
	})
	if err != nil {
		return "", err
	}
	if outcome == OutcomeApplied && s.publisher != nil {
		ev, evErr := tracking.NewStatusEvent(tracking.StatusPayload{
			OrderID: orderID,
			Status:  string(types.StatusAccepted),
			At:      s.clock.Now().UTC(),
		})
		if evErr != nil {
			log.Printf("payments: build accepted status event for order %s: %v", orderID, evErr)
		} else {
			pubCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), publishTimeout)
			if pubErr := s.publisher.PublishEvent(pubCtx, orderID, ev); pubErr != nil {
				log.Printf("payments: publish accepted status event for order %s: %v", orderID, pubErr)
			}
			cancel()
		}
	}
	return outcome, nil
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
