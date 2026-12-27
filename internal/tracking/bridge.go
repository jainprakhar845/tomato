package tracking

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"strings"
	"sync"
	"time"

	goredis "github.com/redis/go-redis/v9"

	platformredis "github.com/jainprakhar845/tomato/internal/platform/redis"
)

const (
	// orderEventsChannelPrefix is the prefix stripped from Redis PSUBSCRIBE
	// channel names to obtain the order id.
	orderEventsChannelPrefix = "events:order:"

	defaultReconnectBase = 50 * time.Millisecond
	defaultReconnectMax  = 2 * time.Second
)

// pubSubItem represents either a subscription control notification (emitted on
// initial subscribe and after every go-redis internal reconnect/resubscribe)
// or a delivered pub/sub message.
type pubSubItem struct {
	subscriptionKind string
	channel          string
	payload          string
}

type patternSub interface {
	Receive(ctx context.Context) (any, error)
	Items() <-chan pubSubItem
	Close() error
}

type patternSubscriber interface {
	PSubscribe(ctx context.Context, pattern string) patternSub
}

type redisPatternSubscriber struct {
	client *goredis.Client
}

func (s redisPatternSubscriber) PSubscribe(ctx context.Context, pattern string) patternSub {
	ps := s.client.PSubscribe(ctx, pattern)
	return &redisPatternSub{ps: ps}
}

type redisPatternSub struct {
	ps   *goredis.PubSub
	once sync.Once
	ch   chan pubSubItem
}

func (r *redisPatternSub) Receive(ctx context.Context) (any, error) {
	return r.ps.Receive(ctx)
}

// Items uses go-redis ChannelWithSubscriptions rather than Channel because
// Channel silently swallows *goredis.Subscription messages and reconnects
// internally without closing the returned Go channel. Receiving *Subscription
// is required to observe real disconnect/reconnect cycles and trigger
// Hub.RequestResnapshot (PLAN §10).
func (r *redisPatternSub) Items() <-chan pubSubItem {
	r.once.Do(func() {
		src := r.ps.ChannelWithSubscriptions()
		dst := make(chan pubSubItem, 64)
		r.ch = dst
		go func() {
			defer close(dst)
			for raw := range src {
				switch v := raw.(type) {
				case *goredis.Subscription:
					if v == nil {
						continue
					}
					dst <- pubSubItem{
						subscriptionKind: v.Kind,
						channel:          v.Channel,
					}
				case *goredis.Message:
					if v == nil {
						continue
					}
					dst <- pubSubItem{
						channel: v.Channel,
						payload: v.Payload,
					}
				}
			}
		}()
	})
	return r.ch
}

func (r *redisPatternSub) Close() error {
	return r.ps.Close()
}

// Bridge maintains one shared Redis PSUBSCRIBE events:order:* connection per
// process and routes decoded events into Hub. When it resubscribes after a
// disconnect (either via go-redis's internal resubscribe control message on
// ChannelWithSubscriptions or via outer reconnect), it calls
// Hub.RequestResnapshot so open SSE connections refresh from Postgres/Redis
// once (PLAN §10).
type Bridge struct {
	sub           patternSubscriber
	hub           *Hub
	reconnectBase time.Duration
	reconnectMax  time.Duration

	readyOnce sync.Once
	ready     chan struct{}
}

// NewBridge creates a Bridge backed by client and hub.
func NewBridge(client *goredis.Client, hub *Hub) *Bridge {
	return newBridgeWithSubscriber(redisPatternSubscriber{client: client}, hub)
}

func newBridgeWithSubscriber(sub patternSubscriber, hub *Hub) *Bridge {
	return &Bridge{
		sub:           sub,
		hub:           hub,
		reconnectBase: defaultReconnectBase,
		reconnectMax:  defaultReconnectMax,
		ready:         make(chan struct{}),
	}
}

// WithReconnectBackoff configures the reconnect delay range. Non-positive
// values keep existing settings.
func (b *Bridge) WithReconnectBackoff(base, maxDelay time.Duration) *Bridge {
	if base > 0 {
		b.reconnectBase = base
	}
	if maxDelay >= b.reconnectBase {
		b.reconnectMax = maxDelay
	}
	return b
}

// Ready is closed once the initial PSUBSCRIBE confirmation succeeds.
func (b *Bridge) Ready() <-chan struct{} {
	return b.ready
}

// Run subscribes to events:order:* and dispatches messages until ctx is
// cancelled. On disconnect/resubscribe it triggers Hub.RequestResnapshot.
func (b *Bridge) Run(ctx context.Context) error {
	if b == nil || b.sub == nil || b.hub == nil {
		return errors.New("tracking: bridge dependencies are not configured")
	}

	connectedOnce := false
	backoff := b.reconnectBase
	for {
		if ctx.Err() != nil {
			return nil
		}

		ps := b.sub.PSubscribe(ctx, platformredis.OrderEventsPattern)
		if _, err := ps.Receive(ctx); err != nil {
			_ = ps.Close()
			if ctx.Err() != nil {
				return nil
			}
			log.Printf("tracking: psubscribe %s failed: %v", platformredis.OrderEventsPattern, err)
			if !waitBackoff(ctx, backoff) {
				return nil
			}
			backoff = nextBackoff(backoff, b.reconnectMax)
			continue
		}

		backoff = b.reconnectBase
		if !connectedOnce {
			connectedOnce = true
			b.readyOnce.Do(func() { close(b.ready) })
		} else {
			// Outer reconnect after the item channel closed: events published
			// during the outage are lost, so ask open streams to resnapshot.
			b.hub.RequestResnapshot()
		}

		b.readLoop(ctx, ps)
		_ = ps.Close()
		if ctx.Err() != nil {
			return nil
		}
		if !waitBackoff(ctx, backoff) {
			return nil
		}
		backoff = nextBackoff(backoff, b.reconnectMax)
	}
}

func (b *Bridge) readLoop(ctx context.Context, ps patternSub) {
	ch := ps.Items()
	for {
		select {
		case <-ctx.Done():
			return
		case item, ok := <-ch:
			if !ok {
				return
			}
			if item.subscriptionKind != "" {
				// go-redis re-sends PSUBSCRIBE after an internal reconnect and
				// emits *goredis.Subscription{Kind: "psubscribe"} when it
				// succeeds. Because Receive already consumed the initial
				// confirmation, any psubscribe control message here means the
				// bridge resubscribed after a disconnect.
				if strings.EqualFold(item.subscriptionKind, "psubscribe") &&
					item.channel == platformredis.OrderEventsPattern {
					b.hub.RequestResnapshot()
				}
				continue
			}
			orderID, event, ok := parsePubSubMessage(item.channel, item.payload)
			if !ok {
				continue
			}
			b.hub.Publish(orderID, event)
		}
	}
}

func parsePubSubMessage(channel, payload string) (string, Event, bool) {
	if !strings.HasPrefix(channel, orderEventsChannelPrefix) {
		return "", Event{}, false
	}
	orderID := strings.ToLower(strings.TrimSpace(strings.TrimPrefix(channel, orderEventsChannelPrefix)))
	if orderID == "" {
		return "", Event{}, false
	}
	var event Event
	if err := json.Unmarshal([]byte(payload), &event); err != nil {
		log.Printf("tracking: ignoring invalid event JSON on %s: %v", channel, err)
		return "", Event{}, false
	}
	if strings.TrimSpace(event.Type) == "" || len(event.Data) == 0 {
		log.Printf("tracking: ignoring incomplete event on %s", channel)
		return "", Event{}, false
	}
	return orderID, event, true
}

func nextBackoff(cur, maxDelay time.Duration) time.Duration {
	next := cur * 2
	if next > maxDelay {
		return maxDelay
	}
	return next
}

func waitBackoff(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
