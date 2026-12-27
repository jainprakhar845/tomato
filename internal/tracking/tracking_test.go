package tracking

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"sync"
	"testing"
	"time"

	goredis "github.com/redis/go-redis/v9"

	platformredis "github.com/jainprakhar845/tomato/internal/platform/redis"
	"github.com/jainprakhar845/tomato/internal/testutil"
)

func TestHub_FanoutIsolationUnsubscribeAndClose(t *testing.T) {
	hub := NewHub(4)
	sub1 := hub.Subscribe("ORDER-1")
	sub2 := hub.Subscribe("order-1")
	subOther := hub.Subscribe("order-2")

	ev, err := NewStatusEvent(StatusPayload{
		OrderID: "order-1",
		Status:  "READY",
		At:      time.Now().UTC(),
	})
	if err != nil {
		t.Fatalf("NewStatusEvent: %v", err)
	}

	hub.Publish("order-1", ev)
	for i, sub := range []*Subscription{sub1, sub2} {
		select {
		case got := <-sub.Events():
			if got.Type != EventStatus || string(got.Data) != string(ev.Data) {
				t.Fatalf("sub%d got %+v, want %+v", i+1, got, ev)
			}
		case <-time.After(time.Second):
			t.Fatalf("sub%d timed out waiting for event", i+1)
		}
	}
	select {
	case got := <-subOther.Events():
		t.Fatalf("order-2 subscriber unexpectedly received %+v", got)
	default:
	}

	hub.Unsubscribe(sub1)
	hub.Unsubscribe(sub1) // idempotent
	if _, ok := <-sub1.Events(); ok {
		t.Fatal("expected unsubscribed channel to be closed")
	}

	hub.Close()
	if _, ok := <-sub2.Events(); ok {
		t.Fatal("expected sub2 channel closed after Hub.Close")
	}
	if _, ok := <-subOther.Events(); ok {
		t.Fatal("expected subOther channel closed after Hub.Close")
	}

	// Subscribing to a closed hub returns an already-closed subscription.
	late := hub.Subscribe("order-1")
	if _, ok := <-late.Events(); ok {
		t.Fatal("expected late subscription channel to be closed")
	}
}

func TestHub_SlowSubscriberTriggersResnapshotWithoutBlocking(t *testing.T) {
	hub := NewHub(1)
	slow := hub.Subscribe("order-1")
	fast := hub.Subscribe("order-1")
	defer hub.Unsubscribe(slow)
	defer hub.Unsubscribe(fast)

	ev1, _ := NewStatusEvent(StatusPayload{OrderID: "order-1", Status: "ACCEPTED", At: time.Now().UTC()})
	ev2, _ := NewStatusEvent(StatusPayload{OrderID: "order-1", Status: "READY", At: time.Now().UTC()})

	hub.Publish("order-1", ev1)
	hub.Publish("order-1", ev2)

	select {
	case <-slow.Resnapshot():
	case <-time.After(time.Second):
		t.Fatal("expected slow subscriber resnapshot signal on buffer overflow")
	}
	select {
	case got := <-fast.Events():
		if got.Type != EventStatus {
			t.Fatalf("fast got %+v", got)
		}
	case <-time.After(time.Second):
		t.Fatal("fast subscriber timed out")
	}
}

type fakePatternSub struct {
	recvErr error
	items   chan pubSubItem
	closed  chan struct{}
	once    sync.Once
}

func (f *fakePatternSub) Receive(_ context.Context) (any, error) {
	if f.recvErr != nil {
		return nil, f.recvErr
	}
	return "subscribed", nil
}

func (f *fakePatternSub) Items() <-chan pubSubItem {
	return f.items
}

func (f *fakePatternSub) Close() error {
	f.once.Do(func() { close(f.closed) })
	return nil
}

type fakePatternSubscriber struct {
	mu      sync.Mutex
	subs    []*fakePatternSub
	onCall  func(call int, sub *fakePatternSub)
	callNum int
}

func (s *fakePatternSubscriber) PSubscribe(_ context.Context, _ string) patternSub {
	s.mu.Lock()
	s.callNum++
	n := s.callNum
	sub := &fakePatternSub{
		items:  make(chan pubSubItem, 4),
		closed: make(chan struct{}),
	}
	s.subs = append(s.subs, sub)
	cb := s.onCall
	s.mu.Unlock()
	if cb != nil {
		cb(n, sub)
	}
	return sub
}

func TestBridge_ResnapshotOnSubscriptionControlMessageAndOuterReconnect(t *testing.T) {
	hub := NewHub(4)
	sub := hub.Subscribe("order-1")
	defer hub.Unsubscribe(sub)

	reconnected := make(chan struct{})
	var firstSub *fakePatternSub
	fake := &fakePatternSubscriber{
		onCall: func(call int, ps *fakePatternSub) {
			switch call {
			case 1:
				firstSub = ps
			case 2:
				// Fail once to exercise reconnect backoff.
				ps.recvErr = errors.New("temporary redis outage")
			case 3:
				close(reconnected)
			}
		},
	}

	bridge := newBridgeWithSubscriber(fake, hub).WithReconnectBackoff(5*time.Millisecond, 20*time.Millisecond)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := make(chan error, 1)
	go func() { done <- bridge.Run(ctx) }()

	select {
	case <-bridge.Ready():
	case <-time.After(time.Second):
		t.Fatal("bridge did not become ready")
	}

	// Initial subscribe must NOT request a resnapshot.
	select {
	case <-sub.Resnapshot():
		t.Fatal("unexpected resnapshot on initial connect")
	case <-time.After(25 * time.Millisecond):
	}

	// Unrelated subscription control messages must NOT trigger resnapshot.
	firstSub.items <- pubSubItem{subscriptionKind: "punsubscribe", channel: platformredis.OrderEventsPattern}
	firstSub.items <- pubSubItem{subscriptionKind: "psubscribe", channel: "events:other:*"}
	select {
	case <-sub.Resnapshot():
		t.Fatal("unexpected resnapshot for non-matching subscription control message")
	case <-time.After(25 * time.Millisecond):
	}

	// Internal go-redis resubscribe emits psubscribe for OrderEventsPattern
	// without closing Items(); this MUST trigger RequestResnapshot.
	firstSub.items <- pubSubItem{subscriptionKind: "psubscribe", channel: platformredis.OrderEventsPattern}
	select {
	case <-sub.Resnapshot():
	case <-time.After(time.Second):
		t.Fatal("expected resnapshot signal on psubscribe control message")
	}

	// Outer reconnect path when Items() closes must also trigger resnapshot.
	close(firstSub.items)
	select {
	case <-reconnected:
	case <-time.After(time.Second):
		t.Fatal("bridge did not reconnect after channel close")
	}
	select {
	case <-sub.Resnapshot():
	case <-time.After(time.Second):
		t.Fatal("expected resnapshot signal after outer reconnect")
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("bridge.Run returned error: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("bridge.Run did not exit on cancel")
	}
}

type tcpDropProxy struct {
	ln     net.Listener
	target string

	mu    sync.Mutex
	conns []net.Conn
}

func startTCPDropProxy(t *testing.T, target string) *tcpDropProxy {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen proxy: %v", err)
	}
	p := &tcpDropProxy{ln: ln, target: target}
	t.Cleanup(func() {
		_ = ln.Close()
		p.dropAll()
	})
	go p.acceptLoop()
	return p
}

func (p *tcpDropProxy) addr() string {
	return p.ln.Addr().String()
}

func (p *tcpDropProxy) dropAll() {
	p.mu.Lock()
	conns := p.conns
	p.conns = nil
	p.mu.Unlock()
	for _, c := range conns {
		_ = c.Close()
	}
}

func (p *tcpDropProxy) acceptLoop() {
	for {
		clientConn, err := p.ln.Accept()
		if err != nil {
			return
		}
		serverConn, err := net.DialTimeout("tcp", p.target, 2*time.Second)
		if err != nil {
			_ = clientConn.Close()
			continue
		}
		p.mu.Lock()
		p.conns = append(p.conns, clientConn, serverConn)
		p.mu.Unlock()

		go func() {
			_, _ = io.Copy(serverConn, clientConn)
			_ = serverConn.Close()
		}()
		go func() {
			_, _ = io.Copy(clientConn, serverConn)
			_ = clientConn.Close()
		}()
	}
}

// TestBridge_RealRedisReconnectTriggersResnapshot verifies that a real
// disconnect/reconnect cycle in go-redis (triggered by dropping the TCP socket
// through a local proxy) emits a *goredis.Subscription control message on
// ChannelWithSubscriptions, triggers Hub.RequestResnapshot, and resumes live
// event delivery.
func TestBridge_RealRedisReconnectTriggersResnapshot(t *testing.T) {
	direct := testutil.Redis(t)
	redisAddr := os.Getenv("TOMATO_TEST_REDIS_ADDR")
	proxy := startTCPDropProxy(t, redisAddr)

	proxiedClient := goredis.NewClient(&goredis.Options{Addr: proxy.addr()})
	t.Cleanup(func() { _ = proxiedClient.Close() })

	hub := NewHub(8)
	bridge := NewBridge(proxiedClient, hub)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := make(chan error, 1)
	go func() { done <- bridge.Run(ctx) }()

	select {
	case <-bridge.Ready():
	case <-time.After(5 * time.Second):
		t.Fatal("bridge did not become ready through proxy")
	}

	orderID := fmt.Sprintf("bridge-reconnect-%d", time.Now().UnixNano())
	sub := hub.Subscribe(orderID)
	defer hub.Unsubscribe(sub)

	// Confirm no resnapshot on initial subscribe.
	select {
	case <-sub.Resnapshot():
		t.Fatal("unexpected resnapshot on initial subscribe")
	case <-time.After(50 * time.Millisecond):
	}

	// Confirm live delivery before disconnect.
	pub := NewRedisPublisher(direct)
	evBefore, err := NewStatusEvent(StatusPayload{OrderID: orderID, Status: "ACCEPTED", At: time.Now().UTC()})
	if err != nil {
		t.Fatalf("NewStatusEvent: %v", err)
	}
	if err := pub.PublishEvent(ctx, orderID, evBefore); err != nil {
		t.Fatalf("PublishEvent before drop: %v", err)
	}
	select {
	case got := <-sub.Events():
		if got.Type != EventStatus {
			t.Fatalf("before drop event = %+v, want status", got)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for event before disconnect")
	}

	// Sever the active TCP connection; proxy keeps listening so go-redis reconnects.
	proxy.dropAll()

	select {
	case <-sub.Resnapshot():
	case <-time.After(8 * time.Second):
		t.Fatal("expected Hub.RequestResnapshot after real Redis disconnect/reconnect")
	}

	// Confirm live event delivery resumes after reconnect.
	evAfter, err := NewStatusEvent(StatusPayload{OrderID: orderID, Status: "READY", At: time.Now().UTC()})
	if err != nil {
		t.Fatalf("NewStatusEvent after drop: %v", err)
	}
	if err := pub.PublishEvent(ctx, orderID, evAfter); err != nil {
		t.Fatalf("PublishEvent after drop: %v", err)
	}
	select {
	case got := <-sub.Events():
		var payload StatusPayload
		if err := json.Unmarshal(got.Data, &payload); err != nil {
			t.Fatalf("unmarshal payload after reconnect: %v", err)
		}
		if payload.Status != "READY" {
			t.Fatalf("after reconnect status = %q, want READY", payload.Status)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for event after reconnect")
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("bridge.Run returned error: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("bridge.Run did not exit cleanly")
	}
}

func TestBridge_RedisPubSubAndIgnoresMalformed(t *testing.T) {
	client := testutil.Redis(t)
	hub := NewHub(8)
	bridge := NewBridge(client, hub)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := make(chan error, 1)
	go func() { done <- bridge.Run(ctx) }()

	select {
	case <-bridge.Ready():
	case <-time.After(5 * time.Second):
		t.Fatal("bridge did not confirm PSUBSCRIBE")
	}

	orderID := fmt.Sprintf("bridge-order-%d", time.Now().UnixNano())
	sub := hub.Subscribe(orderID)
	defer hub.Unsubscribe(sub)

	// Publish malformed payloads first; bridge must ignore them and stay alive.
	_ = client.Publish(ctx, platformredis.OrderEventsChannel(orderID), "not-json").Err()
	_ = client.Publish(ctx, platformredis.OrderEventsChannel(orderID), `{"type":"status"}`).Err()
	_ = client.Publish(ctx, platformredis.OrderEventsChannel(""), `{"type":"status","data":{}}`).Err()

	pub := NewRedisPublisher(client)
	wantEv, err := NewStatusEvent(StatusPayload{
		OrderID: orderID,
		Status:  "READY",
		At:      time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC),
	})
	if err != nil {
		t.Fatalf("NewStatusEvent: %v", err)
	}
	if err := pub.PublishEvent(ctx, orderID, wantEv); err != nil {
		t.Fatalf("PublishEvent: %v", err)
	}

	select {
	case got := <-sub.Events():
		if got.Type != EventStatus {
			t.Fatalf("got event type %q, want status", got.Type)
		}
		var payload StatusPayload
		if err := json.Unmarshal(got.Data, &payload); err != nil {
			t.Fatalf("unmarshal payload: %v", err)
		}
		if payload.OrderID != orderID || payload.Status != "READY" {
			t.Fatalf("payload = %+v", payload)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for bridged event")
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("bridge.Run returned error: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("bridge.Run did not shut down")
	}
}

func TestRedisPublisher_Validation(t *testing.T) {
	var nilPub *RedisPublisher
	if err := nilPub.PublishEvent(context.Background(), "o", Event{Type: EventStatus, Data: json.RawMessage(`{}`)}); err == nil {
		t.Fatal("expected error for nil publisher")
	}
	client := testutil.Redis(t)
	pub := NewRedisPublisher(client)
	if err := pub.PublishEvent(context.Background(), "", Event{Type: EventStatus, Data: json.RawMessage(`{}`)}); err == nil {
		t.Fatal("expected error for empty order id")
	}
	if err := pub.PublishEvent(context.Background(), "o", Event{Type: "", Data: json.RawMessage(`{}`)}); err == nil {
		t.Fatal("expected error for empty event type")
	}
	if err := pub.PublishEvent(context.Background(), "o", Event{Type: EventStatus}); err == nil {
		t.Fatal("expected error for empty event data")
	}
}
