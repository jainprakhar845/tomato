package dispatch

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jainprakhar845/tomato/internal/orders"
	"github.com/jainprakhar845/tomato/internal/payments"
	"github.com/jainprakhar845/tomato/internal/tracking"
	"github.com/jainprakhar845/tomato/internal/types"
)

func seedPlacedOrderWithDue(t *testing.T, env offerTestEnv, city offerSeedCity, idemKey, intervalExpr string) string {
	t.Helper()
	var id string
	if err := env.pool.QueryRow(context.Background(), `
INSERT INTO orders (
  city_id, restaurant_id, customer_id, idempotency_key, request_hash,
  status, total, delivery_lat, delivery_lng, payment_due_at
) VALUES ($1, $2, $3, $4, 'hash', 'PLACED', 120.00, 12.98, 77.60, now() + `+intervalExpr+`)
RETURNING id`, city.cityID, city.restaurantID, city.customerID, idemKey).Scan(&id); err != nil {
		t.Fatalf("seed PLACED order %s: %v", idemKey, err)
	}
	return id
}

// R26: a PLACED order passes its payment deadline while two sweeps run.
// It is cancelled exactly once with PAYMENT_TIMEOUT, produces zero outbox rows,
// publishes one status event, and a later payment.succeeded webhook is recorded
// as ILLEGAL_STATE.
func TestUnpaidExpiry(t *testing.T) {
	env := newOfferTestEnv(t)
	ctx := context.Background()
	city := env.seedCity(t, "R26City")
	orderID := seedPlacedOrderWithDue(t, env, city, "r26-order", "interval '-1 second'")

	pub := &recordingPublisher{}
	start := make(chan struct{})
	var (
		wg             sync.WaitGroup
		totalCancelled atomic.Int64
		errs           = make(chan error, 2)
	)
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			sw := NewUnpaidExpirySweeper(env.pool).WithPublisher(pub)
			<-start
			n, err := sw.SweepOnce(ctx)
			totalCancelled.Add(int64(n))
			errs <- err
		}()
	}
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent SweepOnce: %v", err)
		}
	}
	if totalCancelled.Load() != 1 {
		t.Fatalf("totalCancelled = %d, want 1", totalCancelled.Load())
	}

	var (
		status       string
		cancelReason *string
		cancelledAt  *time.Time
	)
	if err := env.pool.QueryRow(ctx, `
SELECT status, cancel_reason, cancelled_at
FROM orders WHERE id = $1`, orderID).Scan(&status, &cancelReason, &cancelledAt); err != nil {
		t.Fatalf("read order: %v", err)
	}
	if status != string(types.StatusCancelled) || cancelReason == nil || *cancelReason != string(types.CancelPaymentTimeout) || cancelledAt == nil {
		t.Fatalf("order = (status:%s, reason:%v, cancelled_at:%v), want (CANCELLED, PAYMENT_TIMEOUT, non-nil)", status, cancelReason, cancelledAt)
	}

	var outboxCount int
	if err := env.pool.QueryRow(ctx, `SELECT count(*) FROM notifications_outbox`).Scan(&outboxCount); err != nil {
		t.Fatalf("count outbox: %v", err)
	}
	if outboxCount != 0 {
		t.Fatalf("outboxCount = %d, want 0 (restaurant was never engaged)", outboxCount)
	}

	events := pub.snapshot()
	if len(events) != 1 || events[0].orderID != orderID || events[0].event.Type != tracking.EventStatus {
		t.Fatalf("published events = %+v, want 1 status event", events)
	}
	var payload tracking.StatusPayload
	if err := json.Unmarshal(events[0].event.Data, &payload); err != nil {
		t.Fatalf("unmarshal status payload: %v", err)
	}
	if payload.Status != string(types.StatusCancelled) || payload.CancelReason == nil || *payload.CancelReason != string(types.CancelPaymentTimeout) {
		t.Fatalf("status event payload = %+v", payload)
	}

	// A later payment.succeeded webhook must be recorded ILLEGAL_STATE without changing status.
	payStore := payments.NewStore(env.pool, orders.NewStore(env.pool))
	outcome, err := payStore.ApplyWebhookEvent(ctx, payments.ApplyEventParams{
		EventID:    "evt-r26-late",
		EventType:  payments.EventPaymentSucceeded,
		OrderID:    orderID,
		AmountText: "120.00",
	})
	if err != nil {
		t.Fatalf("ApplyWebhookEvent: %v", err)
	}
	if outcome != payments.OutcomeIllegalState {
		t.Fatalf("late webhook outcome = %s, want ILLEGAL_STATE", outcome)
	}
	if err := env.pool.QueryRow(ctx, `SELECT status FROM orders WHERE id = $1`, orderID).Scan(&status); err != nil {
		t.Fatalf("re-read order status: %v", err)
	}
	if status != string(types.StatusCancelled) {
		t.Fatalf("order status after late webhook = %s, want CANCELLED", status)
	}
}

func TestUnpaidExpiry_LeavesFutureAndNonPlacedUntouched(t *testing.T) {
	env := newOfferTestEnv(t)
	ctx := context.Background()
	city := env.seedCity(t, "UnpaidUntouchedCity")

	futurePlaced := seedPlacedOrderWithDue(t, env, city, "uu-future", "interval '10 minutes'")
	accepted := env.seedOrder(t, city, "uu-accepted", types.StatusAccepted)
	ready := env.seedOrder(t, city, "uu-ready", types.StatusReady)
	picked := env.seedOrder(t, city, "uu-picked", types.StatusPickedUp)
	delivered := env.seedOrder(t, city, "uu-delivered", types.StatusDelivered)
	cancelled := env.seedOrder(t, city, "uu-cancelled", types.StatusCancelled)
	for _, id := range []string{accepted, ready, picked, delivered, cancelled} {
		if _, err := env.pool.Exec(ctx, `UPDATE orders SET payment_due_at = now() - interval '5 minutes' WHERE id = $1`, id); err != nil {
			t.Fatalf("backdate payment_due_at for %s: %v", id, err)
		}
	}

	pub := &recordingPublisher{}
	n, err := NewUnpaidExpirySweeper(env.pool).WithPublisher(pub).SweepOnce(ctx)
	if err != nil || n != 0 {
		t.Fatalf("SweepOnce = (%d, %v), want (0, nil)", n, err)
	}
	if got := pub.snapshot(); len(got) != 0 {
		t.Fatalf("unexpected events published: %+v", got)
	}

	var gotStatus string
	if err := env.pool.QueryRow(ctx, `SELECT status FROM orders WHERE id = $1`, futurePlaced).Scan(&gotStatus); err != nil {
		t.Fatalf("read futurePlaced: %v", err)
	}
	if gotStatus != string(types.StatusPlaced) {
		t.Fatalf("futurePlaced status = %s, want PLACED", gotStatus)
	}
}

func TestUnpaidExpiry_RaceWithPaymentSucceeded(t *testing.T) {
	env := newOfferTestEnv(t)
	ctx := context.Background()
	city := env.seedCity(t, "UnpaidPayRaceCity")
	orderID := seedPlacedOrderWithDue(t, env, city, "upr-1", "interval '-1 second'")

	payStore := payments.NewStore(env.pool, orders.NewStore(env.pool))
	sw := NewUnpaidExpirySweeper(env.pool)

	start := make(chan struct{})
	var (
		wg         sync.WaitGroup
		payOutcome string
		payErr     error
		swept      int
		sweepErr   error
	)
	wg.Add(2)
	go func() {
		defer wg.Done()
		<-start
		payOutcome, payErr = payStore.ApplyWebhookEvent(ctx, payments.ApplyEventParams{
			EventID:    "evt-upr-1",
			EventType:  payments.EventPaymentSucceeded,
			OrderID:    orderID,
			AmountText: "120.00",
		})
	}()
	go func() {
		defer wg.Done()
		<-start
		swept, sweepErr = sw.SweepOnce(ctx)
	}()
	close(start)
	wg.Wait()
	if payErr != nil || sweepErr != nil {
		t.Fatalf("race errs: payErr=%v sweepErr=%v", payErr, sweepErr)
	}

	var status string
	if err := env.pool.QueryRow(ctx, `SELECT status FROM orders WHERE id = $1`, orderID).Scan(&status); err != nil {
		t.Fatalf("read order status: %v", err)
	}
	var outbox int
	if err := env.pool.QueryRow(ctx, `SELECT count(*) FROM notifications_outbox`).Scan(&outbox); err != nil {
		t.Fatalf("count outbox: %v", err)
	}

	switch {
	case payOutcome == payments.OutcomeApplied && swept == 0:
		if status != string(types.StatusAccepted) || outbox != 1 {
			t.Fatalf("payment-won inconsistent state: status=%s outbox=%d", status, outbox)
		}
	case payOutcome == payments.OutcomeIllegalState && swept == 1:
		if status != string(types.StatusCancelled) || outbox != 0 {
			t.Fatalf("expiry-won inconsistent state: status=%s outbox=%d", status, outbox)
		}
	default:
		t.Fatalf("unexpected race outcome: payOutcome=%s swept=%d status=%s outbox=%d", payOutcome, swept, status, outbox)
	}
}

type stubUnpaidExpiryStore struct {
	pages    [][]ExpiredUnpaidOrder
	cursors  []string
	outcomes map[string]ExpireUnpaidOutcome
	errs     map[string]error
	pageIdx  int
}

func (s *stubUnpaidExpiryStore) ListExpiredUnpaidOrdersBatch(_ context.Context, afterDueAt *time.Time, afterID string, _ int) ([]ExpiredUnpaidOrder, error) {
	if afterDueAt == nil {
		s.cursors = append(s.cursors, "")
	} else {
		s.cursors = append(s.cursors, afterID)
	}
	if s.pageIdx >= len(s.pages) {
		return nil, nil
	}
	page := s.pages[s.pageIdx]
	s.pageIdx++
	return page, nil
}

func (s *stubUnpaidExpiryStore) ExpireUnpaidOrder(_ context.Context, orderID string) (ExpireUnpaidOutcome, error) {
	if err := s.errs[orderID]; err != nil {
		return ExpireUnpaidOutcome{}, err
	}
	return s.outcomes[orderID], nil
}

func TestUnpaidExpiry_KeysetPublishFailureNilDepsAndRunLoop(t *testing.T) {
	t0 := time.Now().UTC().Add(-time.Minute).Truncate(time.Microsecond)
	rowErr := errors.New("lock timeout")
	pubErr := errors.New("pubsub down")
	stub := &stubUnpaidExpiryStore{
		pages: [][]ExpiredUnpaidOrder{
			{
				{OrderID: "ord-1", PaymentDueAt: t0},
				{OrderID: "ord-2", PaymentDueAt: t0.Add(time.Second)},
			},
			{
				{OrderID: "ord-3", PaymentDueAt: t0.Add(2 * time.Second)},
			},
		},
		errs: map[string]error{"ord-1": rowErr},
		outcomes: map[string]ExpireUnpaidOutcome{
			"ord-2": {Expired: true, OrderID: "ord-2", UpdatedAt: t0},
			"ord-3": {Expired: true, OrderID: "ord-3", UpdatedAt: t0},
		},
	}
	n, err := newUnpaidExpirySweeperWithDeps(stub).
		WithBatchSize(2).
		WithPublisher(&recordingPublisher{err: pubErr}).
		SweepOnce(context.Background())
	if n != 2 || !errors.Is(err, rowErr) || !errors.Is(err, pubErr) {
		t.Fatalf("SweepOnce = (%d, %v), want (2, rowErr+pubErr)", n, err)
	}
	if len(stub.cursors) != 2 || stub.cursors[0] != "" || stub.cursors[1] != "ord-2" {
		t.Fatalf("cursors = %v, want [\"\", \"ord-2\"]", stub.cursors)
	}

	ctx := context.Background()
	var nilSweeper *UnpaidExpirySweeper
	if _, err := nilSweeper.SweepOnce(ctx); err == nil {
		t.Fatal("nil sweeper SweepOnce err = nil, want error")
	}
	if _, err := NewUnpaidExpirySweeper(nil).SweepOnce(ctx); err == nil {
		t.Fatal("nil store SweepOnce err = nil, want error")
	}
	var nilStore *UnpaidExpiryStore
	if _, err := nilStore.ListExpiredUnpaidOrdersBatch(ctx, nil, "", 10); err == nil {
		t.Fatal("nil store ListExpiredUnpaidOrdersBatch err = nil, want error")
	}
	if _, err := nilStore.ExpireUnpaidOrder(ctx, "o1"); err == nil {
		t.Fatal("nil store ExpireUnpaidOrder err = nil, want error")
	}

	env := newOfferTestEnv(t)
	city := env.seedCity(t, "UnpaidRunCity")
	orderID := seedPlacedOrderWithDue(t, env, city, "unpaid-run-1", "interval '-1 second'")
	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	sw := NewUnpaidExpirySweeper(env.pool).WithInterval(30 * time.Millisecond)
	go func() {
		sw.Run(runCtx)
		close(done)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	waitForCondition(t, 3*time.Second, "PLACED order cancelled by Run loop", func() bool {
		var status string
		_ = env.pool.QueryRow(ctx, `SELECT status FROM orders WHERE id = $1`, orderID).Scan(&status)
		return status == string(types.StatusCancelled)
	})
}
