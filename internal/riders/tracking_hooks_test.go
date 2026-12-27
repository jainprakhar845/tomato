package riders

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/jainprakhar845/tomato/internal/platform/clock"
	"github.com/jainprakhar845/tomato/internal/tracking"
)

type recordingTrackingReader struct {
	items []tracking.RiderOrderGeo
	err   error
	calls int
}

func (r *recordingTrackingReader) ListRiderOrdersWithGeo(_ context.Context, _ string) ([]tracking.RiderOrderGeo, error) {
	r.calls++
	return r.items, r.err
}

type recordingPublisher struct {
	events []struct {
		orderID string
		event   tracking.Event
	}
	err error
}

func (p *recordingPublisher) PublishEvent(_ context.Context, orderID string, event tracking.Event) error {
	if p.err != nil {
		return p.err
	}
	p.events = append(p.events, struct {
		orderID string
		event   tracking.Event
	}{orderID: orderID, event: event})
	return nil
}

func TestService_RecordLocation_PublishesLocationAndETAWithoutPostgresOnSteadyState(t *testing.T) {
	now := time.Date(2026, 12, 27, 12, 0, 0, 123000000, time.UTC)
	locations := &recordingLocationStore{offline: []bool{false}} // steady state
	store := &recordingOnlineStore{}
	tr := &recordingTrackingReader{
		items: []tracking.RiderOrderGeo{
			{
				OrderID: "order-with-geo",
				HasGeo:  true,
				Geo: tracking.OrderGeo{
					RestLat: 12.9716,
					RestLng: 77.5946,
					DestLat: 12.9800,
					DestLng: 77.6100,
					Status:  "PICKED_UP",
				},
			},
			{
				OrderID: "order-no-geo",
				HasGeo:  false,
			},
		},
	}
	pub := &recordingPublisher{}

	svc := NewService(store, locations).
		WithClock(clock.NewFake(now)).
		WithTracking(tr).
		WithPublisher(pub).
		WithETASpeed(20)

	if err := svc.RecordLocation(context.Background(), "city-1", "rider-1", 12.972, 77.595); err != nil {
		t.Fatalf("RecordLocation: %v", err)
	}
	if store.calls != 0 {
		t.Fatalf("MarkOnline calls = %d, want 0 on steady-state ping", store.calls)
	}
	if tr.calls != 1 {
		t.Fatalf("tracking reader calls = %d, want 1", tr.calls)
	}
	// order-with-geo -> location + eta; order-no-geo -> location only.
	if len(pub.events) != 3 {
		t.Fatalf("published events = %d, want 3: %+v", len(pub.events), pub.events)
	}
	var loc tracking.LocationPayload
	if err := json.Unmarshal(pub.events[0].event.Data, &loc); err != nil {
		t.Fatalf("unmarshal loc: %v", err)
	}
	if pub.events[0].event.Type != tracking.EventLocation || loc.TS != now.UnixMilli() || loc.RiderID != "rider-1" {
		t.Fatalf("event[0] = (%s, %+v), want location with ts=%d", pub.events[0].event.Type, loc, now.UnixMilli())
	}
	var eta tracking.ETAPayload
	if err := json.Unmarshal(pub.events[1].event.Data, &eta); err != nil {
		t.Fatalf("unmarshal eta: %v", err)
	}
	if pub.events[1].event.Type != tracking.EventETA || eta.TS != now.UnixMilli() || eta.ETASeconds <= 0 {
		t.Fatalf("event[1] = (%s, %+v), want positive eta with ts=%d", pub.events[1].event.Type, eta, now.UnixMilli())
	}
	if pub.events[2].orderID != "order-no-geo" || pub.events[2].event.Type != tracking.EventLocation {
		t.Fatalf("event[2] = (%s, %s), want (order-no-geo, location)", pub.events[2].orderID, pub.events[2].event.Type)
	}
}

func TestService_RecordLocation_TrackingOrPublishFailureDoesNotFailPing(t *testing.T) {
	locations := &recordingLocationStore{offline: []bool{false}}
	store := &recordingOnlineStore{}

	svc1 := NewService(store, locations).
		WithTracking(&recordingTrackingReader{err: errors.New("redis blip")}).
		WithPublisher(&recordingPublisher{})
	if err := svc1.RecordLocation(context.Background(), "city-1", "rider-1", 12.97, 77.59); err != nil {
		t.Fatalf("tracking lookup error must not fail ping, got %v", err)
	}

	locations2 := &recordingLocationStore{offline: []bool{false}}
	svc2 := NewService(store, locations2).
		WithTracking(&recordingTrackingReader{items: []tracking.RiderOrderGeo{{OrderID: "o1", HasGeo: false}}}).
		WithPublisher(&recordingPublisher{err: errors.New("pubsub failed")})
	if err := svc2.RecordLocation(context.Background(), "city-1", "rider-1", 12.97, 77.59); err != nil {
		t.Fatalf("publish error must not fail ping, got %v", err)
	}
	if len(locations.cleared) != 0 || len(locations2.cleared) != 0 {
		t.Fatal("tracking/publish failure must not clear ping key")
	}
}
