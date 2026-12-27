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
	outcome string
	err     error
}

func (s *fakePaymentStore) ApplyPaymentSucceeded(_ context.Context, _ ApplySucceededParams) (string, error) {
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

func TestService_ProcessWebhook_PublishesOnAppliedOnly(t *testing.T) {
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
	if payload.Status != "ACCEPTED" || !payload.At.Equal(now) {
		t.Fatalf("payload = %+v, want ACCEPTED at %v", payload, now)
	}

	// Duplicate delivery must NOT publish again.
	pub.events = nil
	svcDup := NewService(&fakePaymentStore{outcome: OutcomeDuplicate}, "secret").
		WithClock(clock.NewFake(now)).
		WithPublisher(pub)
	outcome, err = svcDup.ProcessWebhook(context.Background(), WebhookEvent{
		ID:        "evt-1",
		Type:      EventPaymentSucceeded,
		OrderID:   "order-1",
		RawAmount: "100.00",
	})
	if err != nil || outcome != OutcomeDuplicate {
		t.Fatalf("ProcessWebhook dup = (%q, %v), want (DUPLICATE, nil)", outcome, err)
	}
	if len(pub.events) != 0 {
		t.Fatalf("duplicate webhook unexpectedly published %+v", pub.events)
	}

	// Publisher error must NOT fail an already committed APPLIED outcome.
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
		t.Fatalf("publish failure must not fail webhook, got (%q, %v)", outcome, err)
	}
}
