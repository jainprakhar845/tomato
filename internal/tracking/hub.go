package tracking

import (
	"strings"
	"sync"
)

// DefaultSubscriberBuffer bounds how many live events are queued per SSE
// connection before the hub flags the subscriber for a snapshot refresh so a
// slow client never blocks the shared pub/sub bridge or other connections.
const DefaultSubscriberBuffer = 64

// Subscription receives live events and snapshot-refresh signals for one order.
type Subscription struct {
	orderID    string
	events     chan Event
	resnapshot chan struct{}
	closed     bool
}

// Events returns the channel delivering live tracking events. It is closed
// when the subscription is unsubscribed or the hub is closed.
func (s *Subscription) Events() <-chan Event {
	return s.events
}

// Resnapshot signals that the subscriber should re-read its snapshot from
// Postgres/Redis (after a bridge resubscribe or buffer overflow).
func (s *Subscription) Resnapshot() <-chan struct{} {
	return s.resnapshot
}

// Hub fans out order tracking events from the shared Redis pub/sub bridge to
// in-process SSE subscribers (PLAN §10).
type Hub struct {
	mu          sync.RWMutex
	bufferSize  int
	subscribers map[string]map[*Subscription]struct{}
	closed      bool
}

// NewHub returns a Hub whose subscriptions buffer up to bufferSize events.
// Non-positive values use DefaultSubscriberBuffer.
func NewHub(bufferSize int) *Hub {
	if bufferSize <= 0 {
		bufferSize = DefaultSubscriberBuffer
	}
	return &Hub{
		bufferSize:  bufferSize,
		subscribers: make(map[string]map[*Subscription]struct{}),
	}
}

// Subscribe registers a new subscriber for orderID. Callers MUST invoke
// Subscribe before reading the initial snapshot (R33).
func (h *Hub) Subscribe(orderID string) *Subscription {
	orderID = strings.ToLower(strings.TrimSpace(orderID))
	sub := &Subscription{
		orderID:    orderID,
		events:     make(chan Event, h.bufferSize),
		resnapshot: make(chan struct{}, 1),
	}

	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		sub.closed = true
		close(sub.events)
		close(sub.resnapshot)
		return sub
	}
	set, ok := h.subscribers[orderID]
	if !ok {
		set = make(map[*Subscription]struct{})
		h.subscribers[orderID] = set
	}
	set[sub] = struct{}{}
	return sub
}

// Unsubscribe removes sub from the hub and closes its channels. Calling it
// more than once is safe.
func (h *Hub) Unsubscribe(sub *Subscription) {
	if sub == nil {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if sub.closed {
		return
	}
	sub.closed = true
	if set, ok := h.subscribers[sub.orderID]; ok {
		delete(set, sub)
		if len(set) == 0 {
			delete(h.subscribers, sub.orderID)
		}
	}
	close(sub.events)
	close(sub.resnapshot)
}

// Publish delivers event to all subscribers registered for orderID without
// blocking. If a subscriber's buffer is full, its resnapshot channel is
// signaled so it refreshes from Postgres/Redis once it catches up.
func (h *Hub) Publish(orderID string, event Event) {
	orderID = strings.ToLower(strings.TrimSpace(orderID))
	h.mu.RLock()
	defer h.mu.RUnlock()
	set := h.subscribers[orderID]
	for sub := range set {
		if sub.closed {
			continue
		}
		select {
		case sub.events <- event:
		default:
			signalResnapshot(sub)
		}
	}
}

// RequestResnapshot asks every active subscriber to re-read its snapshot. It
// is called when the pub/sub bridge resubscribes after a Redis disconnect
// (PLAN §10).
func (h *Hub) RequestResnapshot() {
	h.mu.RLock()
	defer h.mu.RUnlock()
	for _, set := range h.subscribers {
		for sub := range set {
			if sub.closed {
				continue
			}
			signalResnapshot(sub)
		}
	}
}

// Close unsubscribes and closes every active subscriber.
func (h *Hub) Close() {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return
	}
	h.closed = true
	for orderID, set := range h.subscribers {
		for sub := range set {
			if !sub.closed {
				sub.closed = true
				close(sub.events)
				close(sub.resnapshot)
			}
		}
		delete(h.subscribers, orderID)
	}
}

func signalResnapshot(sub *Subscription) {
	select {
	case sub.resnapshot <- struct{}{}:
	default:
	}
}
