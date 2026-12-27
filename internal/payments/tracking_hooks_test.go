package payments

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/jainprakhar845/tomato/internal/platform/clock"
	"github.com/jainprakhar845/tomato/internal/tracking"
)

type fakePaymentStore struct {
	outcome    string
	err        error
	lastParams ApplyEventParams
}

func (s *fakePaymentStore) ApplyWebhookEvent(_ context.Context, params ApplyEventParams) (string, error) {
	s.lastParams = params
	return s.outcome, s.err
}

type fakePaymentPublisher struct {
	events []struct {
		orderID string
		event   tracking.Event
	}
	err error
}

func (p *fakePaymentPublisher) PublishEvent(_ context.Context, orderID string, event tracking.Event) error {
	if p.err != nil {
		return p.err
	}
	p.events = append(p.events, struct {
		orderID string
		event   tracking.Event
	}{orderID: orderID, event: event})
	return nil
}

func TestService_ProcessWebhook_PublishesOnTransitionsOnly(t *testing.T) {
	now := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
	pub := &fakePaymentPublisher{}
	svc := NewService(&fakePaymentStore{outcome: OutcomeApplied}, "secret").
		WithClock(clock.NewFake(now)).
		WithPublisher(pub)

	outcome, err := svc.ProcessWebhook(context.Background(), WebhookEvent{
		ID:        "evt-1",
		Type:      EventPaymentSucceeded,
		OrderID:   "order-1",
		RawAmount: "100.00",
	})
	if err != nil || outcome != OutcomeApplied {
		t.Fatalf("ProcessWebhook = (%q, %v), want (APPLIED, nil)", outcome, err)
	}
	if len(pub.events) != 1 || pub.events[0].orderID != "order-1" || pub.events[0].event.Type != tracking.EventStatus {
		t.Fatalf("events = %+v, want 1 status event", pub.events)
	}
	var payload tracking.StatusPayload
	if err := json.Unmarshal(pub.events[0].event.Data, &payload); err != nil {
		t.Fatalf("unmarshal payload: %v", err)
	}
	if payload.Status != "ACCEPTED" || payload.CancelReason != nil || !payload.At.Equal(now) {
		t.Fatalf("payload = %+v, want ACCEPTED with nil cancel_reason at %v", payload, now)
	}

	// PAYMENT_FAILED must publish CANCELLED with cancel_reason PAYMENT_FAILED.
	pub.events = nil
	failStore := &fakePaymentStore{outcome: OutcomePaymentFailed}
	svcFail := NewService(failStore, "secret").
		WithClock(clock.NewFake(now)).
		WithPublisher(pub)
	outcome, err = svcFail.ProcessWebhook(context.Background(), WebhookEvent{
		ID:      "evt-fail-1",
		Type:    EventPaymentFailed,
		OrderID: "order-1",
	})
	if err != nil || outcome != OutcomePaymentFailed {
		t.Fatalf("ProcessWebhook payment.failed = (%q, %v), want (PAYMENT_FAILED, nil)", outcome, err)
	}
	if len(pub.events) != 1 || pub.events[0].orderID != "order-1" || pub.events[0].event.Type != tracking.EventStatus {
		t.Fatalf("payment.failed events = %+v, want 1 status event", pub.events)
	}
	payload = tracking.StatusPayload{}
	if err := json.Unmarshal(pub.events[0].event.Data, &payload); err != nil {
		t.Fatalf("unmarshal payment.failed payload: %v", err)
	}
	if payload.Status != "CANCELLED" || payload.CancelReason == nil || *payload.CancelReason != "PAYMENT_FAILED" || !payload.At.Equal(now) {
		t.Fatalf("payment.failed payload = %+v, want CANCELLED/PAYMENT_FAILED at %v", payload, now)
	}

	// Non-transition outcomes must NOT publish any tracking event.
	nonPublishing := []struct {
		name      string
		eventType string
		orderID   string
		outcome   string
	}{
		{"duplicate", EventPaymentSucceeded, "order-1", OutcomeDuplicate},
		{"illegal_state", EventPaymentFailed, "order-1", OutcomeIllegalState},
		{"orphan_order", EventPaymentSucceeded, "order-missing", OutcomeOrphanOrder},
		{"unsupported_type", "payment.refunded", "", OutcomeUnsupportedType},
	}
	for _, tc := range nonPublishing {
		t.Run(tc.name, func(t *testing.T) {
			pub.events = nil
			st := &fakePaymentStore{outcome: tc.outcome}
			s := NewService(st, "secret").WithClock(clock.NewFake(now)).WithPublisher(pub)
			got, err := s.ProcessWebhook(context.Background(), WebhookEvent{
				ID:        "evt-" + tc.name,
				Type:      tc.eventType,
				OrderID:   tc.orderID,
				RawAmount: "100.00",
			})
			if err != nil || got != tc.outcome {
				t.Fatalf("ProcessWebhook(%s) = (%q, %v), want (%q, nil)", tc.name, got, err, tc.outcome)
			}
			if len(pub.events) != 0 {
				t.Fatalf("%s unexpectedly published %+v", tc.name, pub.events)
			}
		})
	}

	// Publisher error must NOT fail already committed APPLIED or PAYMENT_FAILED outcomes.
	svcErr := NewService(&fakePaymentStore{outcome: OutcomeApplied}, "secret").
		WithClock(clock.NewFake(now)).
		WithPublisher(&fakePaymentPublisher{err: errors.New("pubsub down")})
	outcome, err = svcErr.ProcessWebhook(context.Background(), WebhookEvent{
		ID:        "evt-2",
		Type:      EventPaymentSucceeded,
		OrderID:   "order-2",
		RawAmount: "50.00",
	})
	if err != nil || outcome != OutcomeApplied {
		t.Fatalf("publish failure must not fail APPLIED webhook, got (%q, %v)", outcome, err)
	}

	svcFailErr := NewService(&fakePaymentStore{outcome: OutcomePaymentFailed}, "secret").
		WithClock(clock.NewFake(now)).
		WithPublisher(&fakePaymentPublisher{err: errors.New("pubsub down")})
	outcome, err = svcFailErr.ProcessWebhook(context.Background(), WebhookEvent{
		ID:      "evt-3",
		Type:    EventPaymentFailed,
		OrderID: "order-3",
	})
	if err != nil || outcome != OutcomePaymentFailed {
		t.Fatalf("publish failure must not fail PAYMENT_FAILED webhook, got (%q, %v)", outcome, err)
	}
}

func TestService_ProcessWebhook_OrderIDValidation(t *testing.T) {
	st := &fakePaymentStore{outcome: OutcomeUnsupportedType}
	svc := NewService(st, "secret")

	// payment.failed requires order_id.
	if _, err := svc.ProcessWebhook(context.Background(), WebhookEvent{
		ID:   "evt-fail-missing-order",
		Type: EventPaymentFailed,
	}); !errors.Is(err, ErrValidation) {
		t.Fatalf("payment.failed without order_id err = %v, want ErrValidation", err)
	}

	// Unsupported event types allow empty order_id.
	outcome, err := svc.ProcessWebhook(context.Background(), WebhookEvent{
		ID:   "evt-unsupported-no-order",
		Type: "charge.disputed",
	})
	if err != nil || outcome != OutcomeUnsupportedType {
		t.Fatalf("unsupported without order_id = (%q, %v), want (UNSUPPORTED_TYPE, nil)", outcome, err)
	}
	if st.lastParams.OrderID != "" || st.lastParams.AmountText != "" {
		t.Fatalf("unsupported params = %+v, want empty OrderID and AmountText", st.lastParams)
	}
}
