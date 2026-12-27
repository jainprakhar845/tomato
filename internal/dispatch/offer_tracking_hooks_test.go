package dispatch

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/jainprakhar845/tomato/internal/platform/clock"
	"github.com/jainprakhar845/tomato/internal/tracking"
	"github.com/jainprakhar845/tomato/internal/types"
)

type fakeOfferStore struct {
	outcome AcceptOfferOutcome
	err     error
}

func (f *fakeOfferStore) CreateOffer(_ context.Context, _ CreateOfferParams) (types.Offer, error) {
	return types.Offer{}, nil
}

func (f *fakeOfferStore) ListActiveOffersForRider(_ context.Context, _, _ string) ([]types.RiderOfferSummary, error) {
	return nil, nil
}

func (f *fakeOfferStore) AcceptOffer(_ context.Context, _ AcceptOfferParams) (AcceptOfferOutcome, error) {
	return f.outcome, f.err
}

type fakeOfferTrackingWriter struct {
	calls []struct {
		riderID string
		orderID string
		geo     tracking.OrderGeo
	}
	err error
}

func (w *fakeOfferTrackingWriter) AddRiderOrder(_ context.Context, riderID, orderID string, geo tracking.OrderGeo) error {
	if w.err != nil {
		return w.err
	}
	w.calls = append(w.calls, struct {
		riderID string
		orderID string
		geo     tracking.OrderGeo
	}{riderID: riderID, orderID: orderID, geo: geo})
	return nil
}

type fakeOfferPublisher struct {
	events []struct {
		orderID string
		event   tracking.Event
	}
	err error
}

func (p *fakeOfferPublisher) PublishEvent(_ context.Context, orderID string, event tracking.Event) error {
	if p.err != nil {
		return p.err
	}
	p.events = append(p.events, struct {
		orderID string
		event   tracking.Event
	}{orderID: orderID, event: event})
	return nil
}

func TestOfferService_AcceptOffer_TrackingAndFailureIsolation(t *testing.T) {
	const (
		riderID = "11111111-1111-4111-8111-111111111111"
		cityID  = "22222222-2222-4222-8222-222222222222"
		offerID = "33333333-3333-4333-8333-333333333333"
		orderID = "44444444-4444-4444-8444-444444444444"
		asgnID  = "55555555-5555-4555-8555-555555555555"
	)
	now := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
	accepted := AcceptOfferOutcome{
		Kind:         acceptOutcomeAccepted,
		OfferID:      offerID,
		OrderID:      orderID,
		CityID:       cityID,
		RiderID:      riderID,
		AssignmentID: asgnID,
		FencingToken: 1,
		OrderStatus:  "READY",
		RestLat:      12.9716,
		RestLng:      77.5946,
		DestLat:      12.9800,
		DestLng:      77.6100,
	}

	tr := &fakeOfferTrackingWriter{}
	pub := &fakeOfferPublisher{}
	svc := NewOfferService(&fakeOfferStore{outcome: accepted}).
		WithTracking(tr).
		WithPublisher(pub).
		WithClock(clock.NewFake(now))

	res, err := svc.AcceptOffer(context.Background(), riderID, cityID, offerID)
	if err != nil || res.Status != types.OfferAccepted {
		t.Fatalf("AcceptOffer = (%+v, %v), want ACCEPTED", res, err)
	}
	if len(tr.calls) != 1 || tr.calls[0].riderID != riderID || tr.calls[0].orderID != orderID || tr.calls[0].geo.Status != "READY" {
		t.Fatalf("AddRiderOrder calls = %+v", tr.calls)
	}
	if len(pub.events) != 1 || pub.events[0].orderID != orderID || pub.events[0].event.Type != tracking.EventAssignment {
		t.Fatalf("events = %+v, want 1 assignment event", pub.events)
	}
	var payload tracking.AssignmentPayload
	if err := json.Unmarshal(pub.events[0].event.Data, &payload); err != nil {
		t.Fatalf("unmarshal payload: %v", err)
	}
	if payload.Status != "ACTIVE" || payload.RiderID == nil || *payload.RiderID != riderID || payload.AssignmentID == nil || *payload.AssignmentID != asgnID {
		t.Fatalf("assignment payload = %+v", payload)
	}

	// Tracking/publish errors must NOT fail committed acceptance.
	svcFail := NewOfferService(&fakeOfferStore{outcome: accepted}).
		WithTracking(&fakeOfferTrackingWriter{err: errors.New("redis down")}).
		WithPublisher(&fakeOfferPublisher{err: errors.New("pubsub down")})
	if res, err := svcFail.AcceptOffer(context.Background(), riderID, cityID, offerID); err != nil || res.Status != types.OfferAccepted {
		t.Fatalf("post-commit error must not fail accept, got (%+v, %v)", res, err)
	}

	// Expired and capacity outcomes must NOT write tracking keys or publish assignment.
	for _, tc := range []struct {
		name    string
		outcome AcceptOfferOutcome
		wantErr error
	}{
		{"expired", AcceptOfferOutcome{Kind: acceptOutcomeExpired, OfferID: offerID, OrderID: orderID, CityID: cityID}, ErrOfferExpired},
		{"capacity", AcceptOfferOutcome{Kind: acceptOutcomeCapacityExceeded, OfferID: offerID, OrderID: orderID, CityID: cityID}, ErrCapacityExceeded},
	} {
		tr.calls = nil
		pub.events = nil
		svcNonAccept := NewOfferService(&fakeOfferStore{outcome: tc.outcome}).WithTracking(tr).WithPublisher(pub)
		if _, err := svcNonAccept.AcceptOffer(context.Background(), riderID, cityID, offerID); !errors.Is(err, tc.wantErr) {
			t.Fatalf("%s: err = %v, want %v", tc.name, err, tc.wantErr)
		}
		if len(tr.calls) != 0 || len(pub.events) != 0 {
			t.Fatalf("%s: unexpected tracking/publish side effects: calls=%v events=%v", tc.name, tr.calls, pub.events)
		}
	}
}
