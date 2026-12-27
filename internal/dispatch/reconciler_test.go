package dispatch

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	platformredis "github.com/jainprakhar845/tomato/internal/platform/redis"
	"github.com/jainprakhar845/tomato/internal/testutil"
	"github.com/jainprakhar845/tomato/internal/types"
)

func TestReconciler_EnqueuesLostAndDueOrdersWithoutTickSpam(t *testing.T) {
	env := newOfferTestEnv(t)
	ctx := context.Background()
	city := env.seedCity(t, "ReconcilerCity")
	rider := env.seedRider(t, city.cityID, 2, true)

	// 1. READY order with dispatch_state (last_enqueued_at IS NULL) whose XADD was never delivered.
	orderLostXadd := env.seedOrder(t, city, "rec-lost", types.StatusReady)

	// 2. Direct-SQL READY order with no dispatch_state row at all.
	var orderNoDS string
	if err := env.pool.QueryRow(ctx, `
INSERT INTO orders (
  city_id, restaurant_id, customer_id, idempotency_key, request_hash,
  status, total, delivery_lat, delivery_lng, payment_due_at
) VALUES ($1, $2, $3, 'rec-nods', 'hash', 'READY', 50, 12.98, 77.60, now() + interval '15 minutes')
RETURNING id`, city.cityID, city.restaurantID, city.customerID).Scan(&orderNoDS); err != nil {
		t.Fatalf("seed direct-SQL READY order: %v", err)
	}

	// 3. Ineligible orders that must never be enqueued.
	_ = env.seedOrder(t, city, "rec-accepted", types.StatusAccepted)
	orderOffered := env.seedOrder(t, city, "rec-offered", types.StatusReady)
	_ = env.insertOfferDirect(t, orderOffered, rider, types.OfferOffered, 30*time.Second, nil)

	orderAssigned := env.seedOrder(t, city, "rec-assigned", types.StatusReady)
	var assignID string
	if err := env.pool.QueryRow(ctx, `
INSERT INTO assignments (order_id, rider_id, fencing_token, status, lease_expires_at)
VALUES ($1, $2, 1, 'ACTIVE', now() + interval '15 minutes')
RETURNING id`, orderAssigned, rider).Scan(&assignID); err != nil {
		t.Fatalf("insert active assignment: %v", err)
	}
	if _, err := env.pool.Exec(ctx, `UPDATE orders SET active_assignment_id = $1 WHERE id = $2`, assignID, orderAssigned); err != nil {
		t.Fatalf("attach active assignment: %v", err)
	}

	orderFuture := env.seedOrder(t, city, "rec-future", types.StatusReady)
	if _, err := env.pool.Exec(ctx, `
UPDATE dispatch_state SET next_attempt_at = now() + interval '30 seconds' WHERE order_id = $1`, orderFuture); err != nil {
		t.Fatalf("set future next_attempt_at: %v", err)
	}

	enq := &fakeEnqueuer{}
	rec := NewReconciler(env.pool, enq).WithReenqueueCooldown(30 * time.Second)

	// First pass picks up orderLostXadd and orderNoDS only.
	n, err := rec.SweepOnce(ctx)
	if err != nil {
		t.Fatalf("SweepOnce #1: %v", err)
	}
	if n != 2 {
		t.Fatalf("SweepOnce #1 enqueued = %d, want 2", n)
	}
	got := enq.snapshot()
	seen := make(map[string]bool, len(got))
	for _, j := range got {
		seen[j.orderID] = true
	}
	if !seen[orderLostXadd] || !seen[orderNoDS] {
		t.Fatalf("SweepOnce #1 jobs = %+v, want {%s, %s}", got, orderLostXadd, orderNoDS)
	}

	// Immediate second pass must NOT spam already-enqueued orders.
	n, err = rec.SweepOnce(ctx)
	if err != nil || n != 0 {
		t.Fatalf("SweepOnce #2 = (%d, %v), want (0, nil)", n, err)
	}

	// After DeferOrder pushes next_attempt_at past last_enqueued_at and time
	// reaches it, reconciler re-enqueues again (and not again right after).
	if _, err := env.pool.Exec(ctx, `
UPDATE dispatch_state
SET attempt = 1,
    last_enqueued_at = now() - interval '10 seconds',
    next_attempt_at = now() - interval '5 seconds'
WHERE order_id = $1`, orderLostXadd); err != nil {
		t.Fatalf("simulate elapsed DeferOrder backoff: %v", err)
	}
	n, err = rec.SweepOnce(ctx)
	if err != nil || n != 1 {
		t.Fatalf("SweepOnce after backoff = (%d, %v), want (1, nil)", n, err)
	}
	n, err = rec.SweepOnce(ctx)
	if err != nil || n != 0 {
		t.Fatalf("SweepOnce right after backoff re-enqueue = (%d, %v), want (0, nil)", n, err)
	}

	// OfferExpiry/LeaseExpiry reset (last_enqueued_at = NULL) triggers immediate re-enqueue.
	if _, err := env.pool.Exec(ctx, `
UPDATE dispatch_state SET last_enqueued_at = NULL, next_attempt_at = now() WHERE order_id = $1`, orderNoDS); err != nil {
		t.Fatalf("simulate expiry reset: %v", err)
	}
	n, err = rec.SweepOnce(ctx)
	if err != nil || n != 1 {
		t.Fatalf("SweepOnce after expiry reset = (%d, %v), want (1, nil)", n, err)
	}

	// Stream loss self-heal: after reenqueueCooldown elapses, reconciler re-enqueues.
	if _, err := env.pool.Exec(ctx, `
UPDATE dispatch_state
SET last_enqueued_at = now() - interval '35 seconds',
    next_attempt_at = now() - interval '40 seconds'
WHERE order_id = $1`, orderLostXadd); err != nil {
		t.Fatalf("simulate stale last_enqueued_at: %v", err)
	}
	n, err = rec.SweepOnce(ctx)
	if err != nil || n != 1 {
		t.Fatalf("SweepOnce after cooldown = (%d, %v), want (1, nil)", n, err)
	}
}

func TestReconciler_EnqueueFailureAndConcurrentListedAtSafety(t *testing.T) {
	env := newOfferTestEnv(t)
	ctx := context.Background()
	city := env.seedCity(t, "RecFailCity")

	orderFail := env.seedOrder(t, city, "rec-fail", types.StatusReady)
	orderOK := env.seedOrder(t, city, "rec-ok", types.StatusReady)

	wantErr := errors.New("redis unavailable")
	enq := &perOrderFailingEnqueuer{fail: map[string]error{orderFail: wantErr}}
	rec := NewReconciler(env.pool, enq)

	n, err := rec.SweepOnce(ctx)
	if n != 1 || !errors.Is(err, wantErr) {
		t.Fatalf("SweepOnce = (%d, %v), want (1, wantErr)", n, err)
	}

	var failLast, okLast *time.Time
	if err := env.pool.QueryRow(ctx, `SELECT last_enqueued_at FROM dispatch_state WHERE order_id = $1`, orderFail).Scan(&failLast); err != nil {
		t.Fatalf("read orderFail last_enqueued_at: %v", err)
	}
	if err := env.pool.QueryRow(ctx, `SELECT last_enqueued_at FROM dispatch_state WHERE order_id = $1`, orderOK).Scan(&okLast); err != nil {
		t.Fatalf("read orderOK last_enqueued_at: %v", err)
	}
	if failLast != nil || okLast == nil {
		t.Fatalf("last_enqueued_at = (fail:%v, ok:%v), want (nil, non-nil)", failLast, okLast)
	}

	// Next tick retries orderFail immediately once Redis recovers.
	delete(enq.fail, orderFail)
	n, err = rec.SweepOnce(ctx)
	if err != nil || n != 1 {
		t.Fatalf("retry SweepOnce = (%d, %v), want (1, nil)", n, err)
	}

	// MarkEnqueued with an older listedAt must never move last_enqueued_at backward
	// or clobber a concurrent DeferOrder whose next_attempt_at is newer than listedAt.
	store := NewReconcilerStore(env.pool)
	older := time.Now().UTC().Add(-20 * time.Second)
	future := time.Now().UTC().Add(10 * time.Second)
	if _, err := env.pool.Exec(ctx, `
UPDATE dispatch_state SET last_enqueued_at = now(), next_attempt_at = $2 WHERE order_id = $1`, orderOK, future); err != nil {
		t.Fatalf("set newer dispatch_state: %v", err)
	}
	var beforeLast time.Time
	if err := env.pool.QueryRow(ctx, `SELECT last_enqueued_at FROM dispatch_state WHERE order_id = $1`, orderOK).Scan(&beforeLast); err != nil {
		t.Fatalf("read beforeLast: %v", err)
	}
	if err := store.MarkEnqueued(ctx, orderOK, older); err != nil {
		t.Fatalf("MarkEnqueued older: %v", err)
	}
	var afterLast time.Time
	var afterNext time.Time
	if err := env.pool.QueryRow(ctx, `SELECT last_enqueued_at, next_attempt_at FROM dispatch_state WHERE order_id = $1`, orderOK).Scan(&afterLast, &afterNext); err != nil {
		t.Fatalf("read after: %v", err)
	}
	if !afterLast.Equal(beforeLast) {
		t.Fatalf("last_enqueued_at moved backward from %v to %v", beforeLast, afterLast)
	}
	if afterNext.Sub(future).Abs() > time.Millisecond {
		t.Fatalf("next_attempt_at changed from %v to %v", future, afterNext)
	}
}

func TestReconciler_EndToEndLostXAddAndNilDepsAndRunLoop(t *testing.T) {
	ctx := context.Background()
	var nilRec *Reconciler
	if _, err := nilRec.SweepOnce(ctx); err == nil {
		t.Fatal("nil reconciler SweepOnce err = nil, want error")
	}
	if _, err := NewReconciler(nil, nil).SweepOnce(ctx); err == nil {
		t.Fatal("nil deps SweepOnce err = nil, want error")
	}
	var nilStore *ReconcilerStore
	if _, _, err := nilStore.ListDueOrders(ctx, time.Second, 10); err == nil {
		t.Fatal("nil store ListDueOrders err = nil, want error")
	}
	if err := nilStore.MarkEnqueued(ctx, "o1", time.Now()); err == nil {
		t.Fatal("nil store MarkEnqueued err = nil, want error")
	}

	env := newOfferTestEnv(t)
	rdb := testutil.Redis(t)
	stream, group := isolatedStreamGroup(t)
	t.Cleanup(func() { _ = rdb.Del(context.Background(), stream).Err() })

	city := env.seedCity(t, "RecE2ECity")
	rider := env.seedRider(t, city.cityID, 2, true)
	seedGeoPing(t, rdb, city.cityID, rider, 12.971, 77.59)
	// READY order whose XADD was never sent to the stream.
	orderID := env.seedOrder(t, city, "rec-e2e-lost", types.StatusReady)

	offerSvc := NewOfferService(NewOfferStore(env.pool))
	worker := NewWorker(platformredis.NewDispatchConsumer(rdb), NewWorkerStore(env.pool), offerSvc).
		WithStream(stream).
		WithGroup(group).
		WithWorkerCount(2).
		WithReadBlock(40 * time.Millisecond)
	if err := worker.EnsureGroup(ctx); err != nil {
		t.Fatalf("EnsureGroup: %v", err)
	}
	rec := NewReconciler(env.pool, platformredis.NewDispatchEnqueuer(rdb).WithStream(stream)).
		WithInterval(30 * time.Millisecond)

	runCtx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		worker.Run(runCtx)
	}()
	go func() {
		defer wg.Done()
		rec.Run(runCtx)
	}()
	t.Cleanup(func() {
		cancel()
		wg.Wait()
	})

	waitForCondition(t, 5*time.Second, "lost-XADD order reconciled and offered", func() bool {
		var offers int
		_ = env.pool.QueryRow(ctx, `SELECT count(*) FROM offers WHERE order_id = $1 AND status = 'OFFERED'`, orderID).Scan(&offers)
		return offers == 1
	})
}

// R14 (full scenario per T13 note): duplicate stream enqueues running
// concurrently with the reconciler and multiple worker consumers yield exactly
// one offer row total, zero pending messages, and one ACTIVE assignment after
// accept.
func TestDispatch_DuplicateJobsWithReconciler(t *testing.T) {
	env := newOfferTestEnv(t)
	rdb := testutil.Redis(t)
	ctx := context.Background()
	stream, group := isolatedStreamGroup(t)
	t.Cleanup(func() { _ = rdb.Del(context.Background(), stream).Err() })

	city := env.seedCity(t, "R14RecCity")
	rider := env.seedRider(t, city.cityID, 2, true)
	seedGeoPing(t, rdb, city.cityID, rider, 12.971, 77.59)
	orderID := env.seedOrder(t, city, "r14-rec-dup", types.StatusReady)

	offerSvc := NewOfferService(NewOfferStore(env.pool))
	enqueuer := platformredis.NewDispatchEnqueuer(rdb).WithStream(stream)
	worker := NewWorker(platformredis.NewDispatchConsumer(rdb), NewWorkerStore(env.pool), offerSvc).
		WithStream(stream).
		WithGroup(group).
		WithWorkerCount(4).
		WithReadBlock(40 * time.Millisecond)
	if err := worker.EnsureGroup(ctx); err != nil {
		t.Fatalf("EnsureGroup: %v", err)
	}
	rec := NewReconciler(env.pool, enqueuer).
		WithInterval(20 * time.Millisecond).
		WithReenqueueCooldown(50 * time.Millisecond)

	runCtx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		worker.Run(runCtx)
	}()
	go func() {
		defer wg.Done()
		rec.Run(runCtx)
	}()

	// Fire duplicate manual enqueues alongside the active reconciler.
	var enqCalls atomic.Int64
	var dupWG sync.WaitGroup
	for i := 0; i < 4; i++ {
		dupWG.Add(1)
		go func() {
			defer dupWG.Done()
			if err := enqueuer.EnqueueReady(ctx, orderID, city.cityID); err == nil {
				enqCalls.Add(1)
			}
		}()
	}
	dupWG.Wait()
	if enqCalls.Load() != 4 {
		cancel()
		wg.Wait()
		t.Fatalf("duplicate enqueues succeeded = %d, want 4", enqCalls.Load())
	}

	waitForCondition(t, 5*time.Second, "offer created and all jobs ACKed", func() bool {
		pending, err := rdb.XPending(ctx, stream, group).Result()
		if err != nil || pending.Count != 0 {
			return false
		}
		var offers int
		_ = env.pool.QueryRow(ctx, `SELECT count(*) FROM offers WHERE order_id = $1`, orderID).Scan(&offers)
		return offers == 1
	})
	cancel()
	wg.Wait()

	var totalOffers int
	var offerID string
	if err := env.pool.QueryRow(ctx, `SELECT count(*) FROM offers WHERE order_id = $1`, orderID).Scan(&totalOffers); err != nil {
		t.Fatalf("count offers: %v", err)
	}
	if totalOffers != 1 {
		t.Fatalf("totalOffers = %d, want 1", totalOffers)
	}
	if err := env.pool.QueryRow(ctx, `SELECT id FROM offers WHERE order_id = $1`, orderID).Scan(&offerID); err != nil {
		t.Fatalf("read offer id: %v", err)
	}
	if _, err := offerSvc.AcceptOffer(ctx, rider, city.cityID, offerID); err != nil {
		t.Fatalf("AcceptOffer: %v", err)
	}
	var activeAssigns int
	if err := env.pool.QueryRow(ctx, `SELECT count(*) FROM assignments WHERE order_id = $1 AND status = 'ACTIVE'`, orderID).Scan(&activeAssigns); err != nil {
		t.Fatalf("count assignments: %v", err)
	}
	if activeAssigns != 1 {
		t.Fatalf("activeAssigns = %d, want 1", activeAssigns)
	}
}
