// Package tracking provides the SSE hub, shared Redis pub/sub bridge, event
// publishing types, and ETA calculation for live order tracking (PLAN §10).
package tracking

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	goredis "github.com/redis/go-redis/v9"

	platformredis "github.com/jainprakhar845/tomato/internal/platform/redis"
)

// SSE event names defined by PLAN §7 #7 and §10.
const (
	EventStatus     = "status"
	EventAssignment = "assignment"
	EventLocation   = "location"
	EventETA        = "eta"
)

// OrderGeo, RiderOrderGeo, and RiderPos alias the Redis tracking types so
// services and stores share one representation without wrapper boilerplate.
type (
	OrderGeo      = platformredis.OrderGeo
	RiderOrderGeo = platformredis.RiderOrderGeo
	RiderPos      = platformredis.RiderPos
)

// Event is one tracking event carried over Redis pub/sub and SSE.
type Event struct {
	Type string          `json:"type"`
	Data json.RawMessage `json:"data"`
}

// StatusPayload is the JSON payload for EventStatus.
type StatusPayload struct {
	OrderID      string    `json:"order_id"`
	Status       string    `json:"status"`
	CancelReason *string   `json:"cancel_reason,omitempty"`
	RiderID      *string   `json:"rider_id,omitempty"`
	At           time.Time `json:"at"`
}

// AssignmentPayload is the JSON payload for EventAssignment.
type AssignmentPayload struct {
	OrderID      string    `json:"order_id"`
	RiderID      *string   `json:"rider_id,omitempty"`
	Status       string    `json:"status"`
	AssignmentID *string   `json:"assignment_id,omitempty"`
	FencingToken *int64    `json:"fencing_token,omitempty"`
	At           time.Time `json:"at"`
}

// LocationPayload is the JSON payload for EventLocation. TS is the server
// receive time of the real ping in Unix milliseconds (PLAN §4.4, §10).
type LocationPayload struct {
	OrderID string  `json:"order_id"`
	RiderID string  `json:"rider_id"`
	Lat     float64 `json:"lat"`
	Lng     float64 `json:"lng"`
	TS      int64   `json:"ts"`
}

// ETAPayload is the JSON payload for EventETA. TS matches the ping's Unix ms.
type ETAPayload struct {
	OrderID    string  `json:"order_id"`
	ETASeconds int     `json:"eta_seconds"`
	DistanceKm float64 `json:"distance_km"`
	TS         int64   `json:"ts"`
}

// NewStatusEvent marshals a status event.
func NewStatusEvent(p StatusPayload) (Event, error) {
	return newEvent(EventStatus, p)
}

// NewAssignmentEvent marshals an assignment event.
func NewAssignmentEvent(p AssignmentPayload) (Event, error) {
	return newEvent(EventAssignment, p)
}

// NewLocationEvent marshals a location event.
func NewLocationEvent(p LocationPayload) (Event, error) {
	return newEvent(EventLocation, p)
}

// NewETAEvent marshals an eta event.
func NewETAEvent(p ETAPayload) (Event, error) {
	return newEvent(EventETA, p)
}

func newEvent(eventType string, payload any) (Event, error) {
	raw, err := json.Marshal(payload)
	if err != nil {
		return Event{}, fmt.Errorf("tracking: marshal %s event: %w", eventType, err)
	}
	return Event{Type: eventType, Data: raw}, nil
}

// Publisher publishes tracking events for an order after DB commit.
type Publisher interface {
	PublishEvent(ctx context.Context, orderID string, event Event) error
}

// RedisPublisher publishes JSON-encoded tracking Events to
// events:order:{order_id}.
type RedisPublisher struct {
	store *platformredis.TrackingStore
}

// NewRedisPublisher returns a RedisPublisher backed by client.
func NewRedisPublisher(client *goredis.Client) *RedisPublisher {
	return &RedisPublisher{store: platformredis.NewTrackingStore(client)}
}

// NewRedisPublisherWithStore returns a RedisPublisher backed by store.
func NewRedisPublisherWithStore(store *platformredis.TrackingStore) *RedisPublisher {
	return &RedisPublisher{store: store}
}

// PublishEvent encodes event as JSON and publishes it to
// events:order:{order_id}.
func (p *RedisPublisher) PublishEvent(ctx context.Context, orderID string, event Event) error {
	if p == nil || p.store == nil {
		return errors.New("tracking: redis publisher is not configured")
	}
	if strings.TrimSpace(orderID) == "" {
		return errors.New("tracking: order_id is required")
	}
	if strings.TrimSpace(event.Type) == "" || len(event.Data) == 0 {
		return errors.New("tracking: event type and data are required")
	}
	raw, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("tracking: marshal event envelope: %w", err)
	}
	return p.store.PublishOrderEvent(ctx, strings.ToLower(strings.TrimSpace(orderID)), raw)
}
