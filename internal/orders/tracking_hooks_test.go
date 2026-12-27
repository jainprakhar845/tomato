package orders

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/jainprakhar845/tomato/internal/tracking"
	"github.com/jainprakhar845/tomato/internal/types"
)

type recordingOrderPublisher struct {
	events []struct {
		orderID string
		event   tracking.Event
	}
	err error
}

func (p *recordingOrderPublisher) PublishEvent(_ context.Context, orderID string, event tracking.Event) error {
	if p.err != nil {
		return p.err
	}
	p.events = append(p.events, struct {
		orderID string
		event   tracking.Event
	}{orderID: orderID, event: event})
	return nil
}

type recordingTrackingUpdater struct {
	updated []struct{ orderID, status string }
	cleared []struct{ riderID, orderID string }
	err     error
}

func (u *recordingTrackingUpdater) UpdateOrderGeoStatus(_ context.Context, orderID, status string) (bool, error) {
	if u.err != nil {
		return false, u.err
	}
	u.updated = append(u.updated, struct{ orderID, status string }{orderID: orderID, status: status})
	return true, nil
}

func (u *recordingTrackingUpdater) ClearOrderTracking(_ context.Context, riderID, orderID string) error {
	if u.err != nil {
		return u.err
	}
	u.cleared = append(u.cleared, struct{ riderID, orderID string }{riderID: riderID, orderID: orderID})
	return nil
}

type cancelWithAssignmentStore struct {
	stubOrderStore
	revoked *RevokedAssignment
}

func (s *cancelWithAssignmentStore) CancelOrderWithDetails(_ context.Context, params CancelOrderParams) (CancelOrderResult, error) {
	res, err := s.stubOrderStore.CancelOrderWithDetails(context.Background(), params)
	if err != nil {
		return CancelOrderResult{}, err
	}
	res.RevokedAssignment = s.revoked
	return res, nil
}

func TestService_TrackingHooks_LifecycleAndFailureIsolation(t *testing.T) {
	asgnID := "assign-1"
	riderID := "rider-1"
	baseOrder := types.Order{
		ID:                 "order-1",
		RestaurantID:       "rest-1",
		CustomerID:         "cust-1",
		Status:             types.StatusAccepted,
		FencingToken:       2,
		ActiveAssignmentID: &asgnID,
		AssignedRiderID:    &riderID,
		UpdatedAt:          time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC),
	}

	// MarkReady publishes status(READY).
	pub := &recordingOrderPublisher{}
	upd := &recordingTrackingUpdater{}
	st := &cancelWithAssignmentStore{stubOrderStore: stubOrderStore{order: baseOrder}}
	svc := newServiceWithStore(st).WithPublisher(pub).WithTracking(upd)

	if _, err := svc.MarkReady(context.Background(), "order-1", ActorRestaurant, "rest-1"); err != nil {
		t.Fatalf("MarkReady: %v", err)
	}
	if len(pub.events) != 1 || pub.events[0].event.Type != tracking.EventStatus {
		t.Fatalf("after MarkReady events = %+v, want 1 status event", pub.events)
	}

	// MarkPickedUp updates ordergeo and publishes status(PICKED_UP).
	pub.events = nil
	if _, err := svc.MarkPickedUp(context.Background(), "order-1", ActorRider, "rider-1", "city-1"); err != nil {
		t.Fatalf("MarkPickedUp: %v", err)
	}
	if len(upd.updated) != 1 || upd.updated[0].orderID != "order-1" || upd.updated[0].status != "PICKED_UP" {
		t.Fatalf("after MarkPickedUp updated = %+v", upd.updated)
	}
	if len(pub.events) != 1 || pub.events[0].event.Type != tracking.EventStatus {
		t.Fatalf("after MarkPickedUp events = %+v", pub.events)
	}

	// MarkDelivered clears tracking and publishes status(DELIVERED) + assignment(COMPLETED).
	pub.events = nil
	if _, err := svc.MarkDelivered(context.Background(), "order-1", ActorRider, "rider-1", "city-1"); err != nil {
		t.Fatalf("MarkDelivered: %v", err)
	}
	if len(upd.cleared) != 1 || upd.cleared[0].riderID != "rider-1" || upd.cleared[0].orderID != "order-1" {
		t.Fatalf("after MarkDelivered cleared = %+v", upd.cleared)
	}
	if len(pub.events) != 2 || pub.events[0].event.Type != tracking.EventStatus || pub.events[1].event.Type != tracking.EventAssignment {
		t.Fatalf("after MarkDelivered events = %+v, want status+assignment", pub.events)
	}
	var asgnPayload tracking.AssignmentPayload
	if err := json.Unmarshal(pub.events[1].event.Data, &asgnPayload); err != nil {
		t.Fatalf("unmarshal assignment payload: %v", err)
	}
	if asgnPayload.Status != "COMPLETED" || asgnPayload.RiderID == nil || *asgnPayload.RiderID != "rider-1" {
		t.Fatalf("assignment payload = %+v, want COMPLETED for rider-1", asgnPayload)
	}

	// CancelOrder with revoked assignment clears tracking and publishes status + assignment(REVOKED).
	pub.events = nil
	upd.cleared = nil
	st.revoked = &RevokedAssignment{ID: "assign-9", RiderID: "rider-9", FencingToken: 3}
	if _, err := svc.CancelOrder(context.Background(), "order-1", ActorCustomer, "cust-1"); err != nil {
		t.Fatalf("CancelOrder: %v", err)
	}
	if len(upd.cleared) != 1 || upd.cleared[0].riderID != "rider-9" || upd.cleared[0].orderID != "order-1" {
		t.Fatalf("after CancelOrder cleared = %+v", upd.cleared)
	}
	if len(pub.events) != 2 || pub.events[0].event.Type != tracking.EventStatus || pub.events[1].event.Type != tracking.EventAssignment {
		t.Fatalf("after CancelOrder events = %+v, want status+assignment", pub.events)
	}
	if err := json.Unmarshal(pub.events[1].event.Data, &asgnPayload); err != nil {
		t.Fatalf("unmarshal cancel assignment payload: %v", err)
	}
	if asgnPayload.Status != "REVOKED" || asgnPayload.RiderID == nil || *asgnPayload.RiderID != "rider-9" {
		t.Fatalf("cancel assignment payload = %+v, want REVOKED for rider-9", asgnPayload)
	}

	// Publisher / tracking errors must NEVER fail committed transitions.
	svcFail := newServiceWithStore(st).
		WithPublisher(&recordingOrderPublisher{err: errors.New("publish down")}).
		WithTracking(&recordingTrackingUpdater{err: errors.New("redis down")})
	if _, err := svcFail.MarkReady(context.Background(), "order-1", ActorRestaurant, "rest-1"); err != nil {
		t.Fatalf("MarkReady failed on post-commit error: %v", err)
	}
	if _, err := svcFail.MarkPickedUp(context.Background(), "order-1", ActorRider, "rider-1", "city-1"); err != nil {
		t.Fatalf("MarkPickedUp failed on post-commit error: %v", err)
	}
	if _, err := svcFail.MarkDelivered(context.Background(), "order-1", ActorRider, "rider-1", "city-1"); err != nil {
		t.Fatalf("MarkDelivered failed on post-commit error: %v", err)
	}
	if _, err := svcFail.CancelOrder(context.Background(), "order-1", ActorCustomer, "cust-1"); err != nil {
		t.Fatalf("CancelOrder failed on post-commit error: %v", err)
	}
}
