package dispatch

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jainprakhar845/tomato/internal/config"
	"github.com/jainprakhar845/tomato/internal/orders"
	"github.com/jainprakhar845/tomato/internal/platform/clock"
	platformredis "github.com/jainprakhar845/tomato/internal/platform/redis"
	"github.com/jainprakhar845/tomato/internal/testutil"
	"github.com/jainprakhar845/tomato/internal/tracking"
	"github.com/jainprakhar845/tomato/internal/types"
)

type recordingPublisher struct {
	mu     sync.Mutex
	events []struct {
		orderID string
		event   tracking.Event
	}
	err error
}

func (p *recordingPublisher) PublishEvent(_ context.Context, orderID string, event tracking.Event) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.err != nil {
		return p.err
	}
	p.events = append(p.events, struct {
		orderID string
		event   tracking.Event
	}{orderID: orderID, event: event})
	return nil
}

func (p *recordingPublisher) snapshot() []struct {
	orderID string
	event   tracking.Event
} {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]struct {
		orderID string
		event   tracking.Event
	}, len(p.events))
	copy(out, p.events)
	return out
}

type failingLeaseTracking struct {
	base         *platformredis.TrackingStore
	getErrFor    map[string]error
	removeErrFor map[string]error
}

func (f *failingLeaseTracking) GetRiderPos(ctx context.Context, riderID string) (tracking.RiderPos, bool, error) {
	if err := f.getErrFor[riderID]; err != nil {
		return tracking.RiderPos{}, false, err
	}
	return f.base.GetRiderPos(ctx, riderID)
}

func (f *failingLeaseTracking) RemoveRiderOrder(ctx context.Context, riderID, orderID string) error {
	if err := f.removeErrFor[riderID]; err != nil {
		return err
	}
	return f.base.RemoveRiderOrder(ctx, riderID, orderID)
}

func acceptForLeaseTest(t *testing.T, env offerTestEnv, trackingStore *platformredis.TrackingStore, orderID, cityID, riderID string, dbFallback time.Duration) string {
	t.Helper()
	ctx := context.Background()
	offerSvc := NewOfferService(NewOfferStore(env.pool)).
		WithDBLeaseFallback(dbFallback).
		WithTracking(trackingStore)
	offer, err := offerSvc.CreateOffer(ctx, orderID, cityID, riderID)
	if err != nil {
		t.Fatalf("CreateOffer(%s, %s): %v", orderID, riderID, err)
	}
	if _, err := offerSvc.AcceptOffer(ctx, riderID, cityID, offer.ID); err != nil {
		t.Fatalf("AcceptOffer(%s, %s): %v", offer.ID, riderID, err)
	}
	var assignID string
	if err := env.pool.QueryRow(ctx, `SELECT active_assignment_id FROM orders WHERE id = $1`, orderID).Scan(&assignID); err != nil {
		t.Fatalf("read active_assignment_id for %s: %v", orderID, err)
	}
	return assignID
}

// R20: rider 1 accepts and stops pinging; lease expires; lease sweep revokes
// rider 1's assignment, writes RIDER_ORDER_REVOKED, clears orders_of:rider1,
// publishes REVOKED, resets dispatch_state, and re-enqueues; rider 2 is
// offered (rider 1 skipped via cooldown) and accepts; rider 1's PICKED_UP gets
// ErrRiderNotAssigned (409); rider 2's PICKED_UP succeeds.
func TestLease_RiderGhosted_Reassignment(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://unused:unused@localhost:5432/unused")
	t.Setenv("JWT_SECRET", "test-secret")
	t.Setenv("ASSIGNMENT_LEASE_SECONDS", "1")
	cfg, err := config.Load()
	if err != nil {
		t.Fatalf("config.Load: %v", err)
	}
	if cfg.AssignmentLease != time.Second {
		t.Fatalf("AssignmentLease = %v, want 1s", cfg.AssignmentLease)
	}

	env := newOfferTestEnv(t)
	rdb := testutil.Redis(t)
	ctx := context.Background()
	stream, group := isolatedStreamGroup(t)
	t.Cleanup(func() { _ = rdb.Del(context.Background(), stream).Err() })

	city := env.seedCity(t, "R20City")
	rider1 := env.seedRider(t, city.cityID, 2, true)
	rider2 := env.seedRider(t, city.cityID, 2, true)
	cleanupRiderRedis(t, rdb, city.cityID, rider1, rider2)

	locStore := platformredis.NewRiderLocationStore(rdb).WithPingTTL(60 * time.Second)
	trackingStore := platformredis.NewTrackingStore(rdb)
	orderID := env.seedOrder(t, city, "r20-order", types.StatusReady)
	t.Cleanup(func() {
		_ = rdb.Del(context.Background(),
			platformredis.OrdersOfRiderKey(rider1),
			platformredis.OrdersOfRiderKey(rider2),
			platformredis.OrderGeoKey(orderID),
		).Err()
	})

	baseTime := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
	if _, err := locStore.RecordPing(ctx, city.cityID, rider1, 12.971, 77.59, baseTime); err != nil {
		t.Fatalf("RecordPing rider1: %v", err)
	}
	if _, err := locStore.RecordPing(ctx, city.cityID, rider2, 12.980, 77.59, time.Now().UTC()); err != nil {
		t.Fatalf("RecordPing rider2: %v", err)
	}

	assign1 := acceptForLeaseTest(t, env, trackingStore, orderID, city.cityID, rider1, 15*time.Minute)

	// Confirm orders_of:rider1 contains orderID before revocation.
	isMember, err := rdb.SIsMember(ctx, platformredis.OrdersOfRiderKey(rider1), orderID).Result()
	if err != nil || !isMember {
		t.Fatalf("orders_of:rider1 membership before revoke = (%v, %v), want true", isMember, err)
	}

	// Simulate stale dispatch_state so we verify revocation resets it cleanly.
	if _, err := env.pool.Exec(ctx, `
UPDATE dispatch_state
SET attempt = 3, last_enqueued_at = now(), next_attempt_at = now() + interval '30 seconds'
WHERE order_id = $1`, orderID); err != nil {
		t.Fatalf("seed stale dispatch_state: %v", err)
	}

	enq := &fakeEnqueuer{}
	pub := &recordingPublisher{}
	// Clock is 2s past rider1's last ping (> ASSIGNMENT_LEASE_SECONDS=1s).
	sweeper := NewLeaseSweeper(env.pool, trackingStore, enq).
		WithLeaseTimeout(cfg.AssignmentLease).
		WithClock(clock.NewFake(baseTime.Add(2 * time.Second))).
		WithPublisher(pub)

	revoked, err := sweeper.SweepOnce(ctx)
	if err != nil {
		t.Fatalf("SweepOnce: %v", err)
	}
	if revoked != 1 {
		t.Fatalf("revoked = %d, want 1", revoked)
	}

	// Assignment 1 is REVOKED with ended_at set; orders.active_assignment_id cleared.
	var assignStatus string
	var endedAt *time.Time
	if err := env.pool.QueryRow(ctx, `SELECT status, ended_at FROM assignments WHERE id = $1`, assign1).Scan(&assignStatus, &endedAt); err != nil {
		t.Fatalf("read assign1: %v", err)
	}
	if assignStatus != string(types.AssignmentRevoked) || endedAt == nil {
		t.Fatalf("assign1 = (%s, %v), want (REVOKED, non-nil)", assignStatus, endedAt)
	}
	var activeAssign *string
	if err := env.pool.QueryRow(ctx, `SELECT active_assignment_id FROM orders WHERE id = $1`, orderID).Scan(&activeAssign); err != nil {
		t.Fatalf("read active_assignment_id: %v", err)
	}
	if activeAssign != nil {
		t.Fatalf("active_assignment_id = %v, want nil", *activeAssign)
	}

	// RIDER_ORDER_REVOKED outbox row exists for rider1.
	var (
		outboxCount int
		rawPayload  []byte
	)
	if err := env.pool.QueryRow(ctx, `
SELECT count(*), max(payload::text)::jsonb
FROM notifications_outbox
WHERE recipient_type = 'rider' AND recipient_id = $1 AND type = 'RIDER_ORDER_REVOKED'`, rider1).Scan(&outboxCount, &rawPayload); err != nil {
		t.Fatalf("read outbox: %v", err)
	}
	if outboxCount != 1 {
		t.Fatalf("RIDER_ORDER_REVOKED count = %d, want 1", outboxCount)
	}
	var outboxBody struct {
		OrderID      string `json:"order_id"`
		AssignmentID string `json:"assignment_id"`
		FencingToken int64  `json:"fencing_token"`
		Reason       string `json:"reason"`
	}
	if err := json.Unmarshal(rawPayload, &outboxBody); err != nil {
		t.Fatalf("unmarshal outbox payload: %v", err)
	}
	if outboxBody.OrderID != orderID || outboxBody.AssignmentID != assign1 || outboxBody.FencingToken != 1 || outboxBody.Reason != "LEASE_EXPIRED" {
		t.Fatalf("outbox payload = %+v", outboxBody)
	}

	// dispatch_state is durably reset and immediately due.
	var (
		attempt        int
		lastEnqueuedAt *time.Time
		dueNow         bool
	)
	if err := env.pool.QueryRow(ctx, `
SELECT attempt, last_enqueued_at, next_attempt_at <= now()
FROM dispatch_state
WHERE order_id = $1`, orderID).Scan(&attempt, &lastEnqueuedAt, &dueNow); err != nil {
		t.Fatalf("read dispatch_state: %v", err)
	}
	if attempt != 0 || lastEnqueuedAt != nil || !dueNow {
		t.Fatalf("dispatch_state = (attempt:%d, last_enqueued_at:%v, dueNow:%v), want (0, nil, true)", attempt, lastEnqueuedAt, dueNow)
	}

	// orders_of:rider1 cleaned up while ordergeo: remains intact for READY order.
	isMember, err = rdb.SIsMember(ctx, platformredis.OrdersOfRiderKey(rider1), orderID).Result()
	if err != nil || isMember {
		t.Fatalf("orders_of:rider1 membership after revoke = (%v, %v), want false", isMember, err)
	}
	if _, hasGeo, err := trackingStore.GetOrderGeo(ctx, orderID); err != nil || !hasGeo {
		t.Fatalf("ordergeo after READY lease revoke = (hasGeo:%v, err:%v), want true", hasGeo, err)
	}

	// Published assignment event carries REVOKED for rider1.
	events := pub.snapshot()
	if len(events) != 1 || events[0].orderID != orderID || events[0].event.Type != tracking.EventAssignment {
		t.Fatalf("published events = %+v, want 1 assignment event", events)
	}
	var evPayload tracking.AssignmentPayload
	if err := json.Unmarshal(events[0].event.Data, &evPayload); err != nil {
		t.Fatalf("unmarshal assignment event: %v", err)
	}
	if evPayload.Status != string(types.AssignmentRevoked) || evPayload.RiderID == nil || *evPayload.RiderID != rider1 || evPayload.AssignmentID == nil || *evPayload.AssignmentID != assign1 {
		t.Fatalf("assignment event payload = %+v", evPayload)
	}

	// Order was re-enqueued; worker skips rider1 (cooldown) and offers rider2.
	jobs := enq.snapshot()
	if len(jobs) != 1 || jobs[0].orderID != orderID || jobs[0].cityID != city.cityID {
		t.Fatalf("reenqueued jobs = %+v, want 1 for (%s, %s)", jobs, orderID, city.cityID)
	}
	consumer := platformredis.NewDispatchConsumer(rdb)
	offerSvc := NewOfferService(NewOfferStore(env.pool)).WithTracking(trackingStore)
	worker := NewWorker(consumer, NewWorkerStore(env.pool), offerSvc).
		WithStream(stream).
		WithGroup(group).
		WithCooldown(90 * time.Second)
	if err := worker.EnsureGroup(ctx); err != nil {
		t.Fatalf("EnsureGroup: %v", err)
	}
	xaddJob(t, rdb, stream, jobs[0].orderID, jobs[0].cityID)
	readJobs, err := consumer.ReadJobs(ctx, stream, group, "c-0", 1, 50*time.Millisecond)
	if err != nil || len(readJobs) != 1 {
		t.Fatalf("ReadJobs = (%+v, %v), want 1", readJobs, err)
	}
	if err := worker.ProcessJob(ctx, readJobs[0]); err != nil {
		t.Fatalf("ProcessJob re-dispatch: %v", err)
	}

	var offer2ID, offeredRider string
	if err := env.pool.QueryRow(ctx, `SELECT id, rider_id FROM offers WHERE order_id = $1 AND status = 'OFFERED'`, orderID).Scan(&offer2ID, &offeredRider); err != nil {
		t.Fatalf("read re-dispatched offer: %v", err)
	}
	if offeredRider != rider2 {
		t.Fatalf("re-dispatched offer went to %s, want rider2=%s", offeredRider, rider2)
	}
	if _, err := offerSvc.AcceptOffer(ctx, rider2, city.cityID, offer2ID); err != nil {
		t.Fatalf("rider2 AcceptOffer: %v", err)
	}

	orderSvc := orders.NewService(orders.NewStore(env.pool))
	if _, err := orderSvc.MarkPickedUp(ctx, orderID, orders.ActorRider, rider1, city.cityID); !errors.Is(err, orders.ErrRiderNotAssigned) {
		t.Fatalf("rider1 late PICKED_UP err = %v, want ErrRiderNotAssigned (409)", err)
	}
	picked, err := orderSvc.MarkPickedUp(ctx, orderID, orders.ActorRider, rider2, city.cityID)
	if err != nil || picked.Status != types.StatusPickedUp {
		t.Fatalf("rider2 PICKED_UP = (%s, %v), want PICKED_UP", picked.Status, err)
	}
}

// R21: while pos:{rider_id} exists and is fresh, the DB fallback
// lease_expires_at must never revoke the assignment. Once pos: is deleted,
// revocation occurs only after lease_expires_at < now().
func TestLease_FallbackOnlyWhenPosMissing(t *testing.T) {
	env := newOfferTestEnv(t)
	rdb := testutil.Redis(t)
	ctx := context.Background()

	city := env.seedCity(t, "R21City")
	rider := env.seedRider(t, city.cityID, 2, true)
	cleanupRiderRedis(t, rdb, city.cityID, rider)

	locStore := platformredis.NewRiderLocationStore(rdb).WithPingTTL(60 * time.Second)
	trackingStore := platformredis.NewTrackingStore(rdb)
	orderID := env.seedOrder(t, city, "r21-order", types.StatusReady)
	t.Cleanup(func() {
		_ = rdb.Del(context.Background(), platformredis.OrdersOfRiderKey(rider), platformredis.OrderGeoKey(orderID)).Err()
	})

	assignID := acceptForLeaseTest(t, env, trackingStore, orderID, city.cityID, rider, 15*time.Minute)
	// Move fallback lease_expires_at into the past while rider keeps pinging.
	if _, err := env.pool.Exec(ctx, `UPDATE assignments SET lease_expires_at = now() - interval '1 minute' WHERE id = $1`, assignID); err != nil {
		t.Fatalf("backdate lease_expires_at: %v", err)
	}
	if _, err := locStore.RecordPing(ctx, city.cityID, rider, 12.971, 77.59, time.Now().UTC()); err != nil {
		t.Fatalf("RecordPing: %v", err)
	}

	enq := &fakeEnqueuer{}
	sweeper := NewLeaseSweeper(env.pool, trackingStore, enq).WithLeaseTimeout(240 * time.Second)

	// 1. pos: exists and is fresh -> MUST NOT revoke even though lease_expires_at is past.
	revoked, err := sweeper.SweepOnce(ctx)
	if err != nil || revoked != 0 {
		t.Fatalf("SweepOnce with fresh pos: = (%d, %v), want (0, nil)", revoked, err)
	}

	// 2. Delete pos:, but push lease_expires_at into the future -> MUST NOT revoke yet.
	if err := rdb.Del(ctx, platformredis.PosKey(rider)).Err(); err != nil {
		t.Fatalf("del pos: %v", err)
	}
	if _, err := env.pool.Exec(ctx, `UPDATE assignments SET lease_expires_at = now() + interval '10 seconds' WHERE id = $1`, assignID); err != nil {
		t.Fatalf("set future lease_expires_at: %v", err)
	}
	revoked, err = sweeper.SweepOnce(ctx)
	if err != nil || revoked != 0 {
		t.Fatalf("SweepOnce with missing pos: before fallback deadline = (%d, %v), want (0, nil)", revoked, err)
	}

	// 3. Fallback deadline passes with pos: missing -> MUST revoke.
	if _, err := env.pool.Exec(ctx, `UPDATE assignments SET lease_expires_at = now() - interval '1 second' WHERE id = $1`, assignID); err != nil {
		t.Fatalf("expire fallback lease_expires_at: %v", err)
	}
	revoked, err = sweeper.SweepOnce(ctx)
	if err != nil || revoked != 1 {
		t.Fatalf("SweepOnce with missing pos: past fallback deadline = (%d, %v), want (1, nil)", revoked, err)
	}
	var status string
	if err := env.pool.QueryRow(ctx, `SELECT status FROM assignments WHERE id = $1`, assignID).Scan(&status); err != nil {
		t.Fatalf("read assignment status: %v", err)
	}
	if status != string(types.AssignmentRevoked) {
		t.Fatalf("assignment status = %s, want REVOKED", status)
	}
	if jobs := enq.snapshot(); len(jobs) != 1 || jobs[0].orderID != orderID {
		t.Fatalf("reenqueued jobs = %+v, want 1 for %s", jobs, orderID)
	}
}

func TestLeaseSweeper_PickedUpAndRedisErrorsAndPostCommitFailures(t *testing.T) {
	env := newOfferTestEnv(t)
	rdb := testutil.Redis(t)
	ctx := context.Background()

	city := env.seedCity(t, "LeaseEdgeCity")
	rPicked := env.seedRider(t, city.cityID, 2, true)
	rRedisErr := env.seedRider(t, city.cityID, 2, true)
	rPostFail := env.seedRider(t, city.cityID, 2, true)
	cleanupRiderRedis(t, rdb, city.cityID, rPicked, rRedisErr, rPostFail)

	trackingStore := platformredis.NewTrackingStore(rdb)
	locStore := platformredis.NewRiderLocationStore(rdb).WithPingTTL(60 * time.Second)
	orderSvc := orders.NewService(orders.NewStore(env.pool))

	// 1. PICKED_UP order with missing pos: AND past lease_expires_at -> never revoked.
	orderPicked := env.seedOrder(t, city, "le-picked", types.StatusReady)
	assignPicked := acceptForLeaseTest(t, env, trackingStore, orderPicked, city.cityID, rPicked, 15*time.Minute)
	if _, err := orderSvc.MarkPickedUp(ctx, orderPicked, orders.ActorRider, rPicked, city.cityID); err != nil {
		t.Fatalf("MarkPickedUp: %v", err)
	}
	if _, err := env.pool.Exec(ctx, `UPDATE assignments SET lease_expires_at = now() - interval '1 hour' WHERE id = $1`, assignPicked); err != nil {
		t.Fatalf("backdate picked assignment: %v", err)
	}

	// 2. READY order where Redis GetRiderPos fails AND lease_expires_at is past -> MUST NOT fall back to DB lease.
	orderRedisErr := env.seedOrder(t, city, "le-redis-err", types.StatusReady)
	assignRedisErr := acceptForLeaseTest(t, env, trackingStore, orderRedisErr, city.cityID, rRedisErr, 15*time.Minute)
	if _, err := env.pool.Exec(ctx, `UPDATE assignments SET lease_expires_at = now() - interval '1 hour' WHERE id = $1`, assignRedisErr); err != nil {
		t.Fatalf("backdate redis-err assignment: %v", err)
	}

	// 3. READY order with expired pos: where post-commit RemoveRiderOrder, PublishEvent, and EnqueueReady all fail.
	orderPostFail := env.seedOrder(t, city, "le-post-fail", types.StatusReady)
	assignPostFail := acceptForLeaseTest(t, env, trackingStore, orderPostFail, city.cityID, rPostFail, 15*time.Minute)
	if _, err := locStore.RecordPing(ctx, city.cityID, rPostFail, 12.971, 77.59, time.Now().UTC().Add(-10*time.Minute)); err != nil {
		t.Fatalf("seed stale ping: %v", err)
	}
	t.Cleanup(func() {
		_ = rdb.Del(context.Background(),
			platformredis.OrdersOfRiderKey(rPicked),
			platformredis.OrdersOfRiderKey(rRedisErr),
			platformredis.OrdersOfRiderKey(rPostFail),
			platformredis.OrderGeoKey(orderPicked),
			platformredis.OrderGeoKey(orderRedisErr),
			platformredis.OrderGeoKey(orderPostFail),
		).Err()
	})

	getErr := errors.New("redis read timeout")
	remErr := errors.New("redis srem failed")
	pubErr := errors.New("pubsub failed")
	enqErr := errors.New("xadd failed")

	fTrack := &failingLeaseTracking{
		base:         trackingStore,
		getErrFor:    map[string]error{rRedisErr: getErr},
		removeErrFor: map[string]error{rPostFail: remErr},
	}
	enq := &perOrderFailingEnqueuer{fail: map[string]error{orderPostFail: enqErr}}
	pub := &recordingPublisher{err: pubErr}

	revoked, err := NewLeaseSweeper(env.pool, fTrack, enq).
		WithBatchSize(1). // force keyset pagination across all rows
		WithLeaseTimeout(240 * time.Second).
		WithPublisher(pub).
		SweepOnce(ctx)
	if revoked != 1 {
		t.Fatalf("revoked = %d, want 1 (only orderPostFail)", revoked)
	}
	for _, want := range []error{getErr, remErr, pubErr, enqErr} {
		if !errors.Is(err, want) {
			t.Fatalf("SweepOnce err = %v, missing %v", err, want)
		}
	}

	checkStatus := func(assignID, want string) {
		t.Helper()
		var got string
		if err := env.pool.QueryRow(ctx, `SELECT status FROM assignments WHERE id = $1`, assignID).Scan(&got); err != nil {
			t.Fatalf("read assignment %s: %v", assignID, err)
		}
		if got != want {
			t.Fatalf("assignment %s status = %s, want %s", assignID, got, want)
		}
	}
	checkStatus(assignPicked, string(types.AssignmentActive))
	checkStatus(assignRedisErr, string(types.AssignmentActive))
	checkStatus(assignPostFail, string(types.AssignmentRevoked))

	// Post-commit failures must leave dispatch_state durably due.
	var lastEnq *time.Time
	var dueNow bool
	if err := env.pool.QueryRow(ctx, `
SELECT last_enqueued_at, next_attempt_at <= now()
FROM dispatch_state WHERE order_id = $1`, orderPostFail).Scan(&lastEnq, &dueNow); err != nil {
		t.Fatalf("read dispatch_state: %v", err)
	}
	if lastEnq != nil || !dueNow {
		t.Fatalf("orderPostFail dispatch_state = (last_enqueued_at:%v, dueNow:%v), want (nil, true)", lastEnq, dueNow)
	}
}

func TestLeaseSweeper_ConcurrentSweepersAndPickupRace(t *testing.T) {
	env := newOfferTestEnv(t)
	rdb := testutil.Redis(t)
	ctx := context.Background()

	city := env.seedCity(t, "LeaseRaceCity")
	rider := env.seedRider(t, city.cityID, 2, true)
	cleanupRiderRedis(t, rdb, city.cityID, rider)
	trackingStore := platformredis.NewTrackingStore(rdb)
	locStore := platformredis.NewRiderLocationStore(rdb).WithPingTTL(60 * time.Second)

	// 1. Concurrent sweepers revoke exactly once.
	order1 := env.seedOrder(t, city, "lr-conc", types.StatusReady)
	_ = acceptForLeaseTest(t, env, trackingStore, order1, city.cityID, rider, 15*time.Minute)
	if _, err := locStore.RecordPing(ctx, city.cityID, rider, 12.971, 77.59, time.Now().UTC().Add(-10*time.Minute)); err != nil {
		t.Fatalf("seed stale ping: %v", err)
	}
	t.Cleanup(func() {
		_ = rdb.Del(context.Background(), platformredis.OrdersOfRiderKey(rider), platformredis.OrderGeoKey(order1)).Err()
	})

	enq := &fakeEnqueuer{}
	const workers = 4
	start := make(chan struct{})
	var (
		wg           sync.WaitGroup
		totalRevoked atomic.Int64
		errs         = make(chan error, workers)
	)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			sw := NewLeaseSweeper(env.pool, trackingStore, enq).WithLeaseTimeout(240 * time.Second)
			<-start
			n, err := sw.SweepOnce(ctx)
			totalRevoked.Add(int64(n))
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
	if totalRevoked.Load() != 1 {
		t.Fatalf("totalRevoked = %d, want 1", totalRevoked.Load())
	}
	if jobs := enq.snapshot(); len(jobs) != 1 {
		t.Fatalf("reenqueued jobs = %d, want 1", len(jobs))
	}

	// 2. Sweep vs PICKED_UP race serializes cleanly on the orders lock.
	order2 := env.seedOrder(t, city, "lr-pickup", types.StatusReady)
	assign2 := acceptForLeaseTest(t, env, trackingStore, order2, city.cityID, rider, 15*time.Minute)
	t.Cleanup(func() {
		_ = rdb.Del(context.Background(), platformredis.OrderGeoKey(order2)).Err()
	})
	orderSvc := orders.NewService(orders.NewStore(env.pool))
	sw2 := NewLeaseSweeper(env.pool, trackingStore, &fakeEnqueuer{}).WithLeaseTimeout(240 * time.Second)

	raceStart := make(chan struct{})
	var (
		raceWG      sync.WaitGroup
		pickupErr   error
		sweepErr    error
		sweepRevoke int
	)
	raceWG.Add(2)
	go func() {
		defer raceWG.Done()
		<-raceStart
		_, pickupErr = orderSvc.MarkPickedUp(ctx, order2, orders.ActorRider, rider, city.cityID)
	}()
	go func() {
		defer raceWG.Done()
		<-raceStart
		sweepRevoke, sweepErr = sw2.SweepOnce(ctx)
	}()
	close(raceStart)
	raceWG.Wait()
	if sweepErr != nil {
		t.Fatalf("race SweepOnce err: %v", sweepErr)
	}

	var oStatus, aStatus string
	if err := env.pool.QueryRow(ctx, `SELECT status FROM orders WHERE id = $1`, order2).Scan(&oStatus); err != nil {
		t.Fatalf("read order2 status: %v", err)
	}
	if err := env.pool.QueryRow(ctx, `SELECT status FROM assignments WHERE id = $1`, assign2).Scan(&aStatus); err != nil {
		t.Fatalf("read assign2 status: %v", err)
	}
	var outboxCount int
	if err := env.pool.QueryRow(ctx, `
SELECT count(*) FROM notifications_outbox
WHERE type = 'RIDER_ORDER_REVOKED' AND payload->>'assignment_id' = $1`, assign2).Scan(&outboxCount); err != nil {
		t.Fatalf("count outbox for assign2: %v", err)
	}

	switch {
	case pickupErr == nil && sweepRevoke == 0:
		if oStatus != string(types.StatusPickedUp) || aStatus != string(types.AssignmentActive) || outboxCount != 0 {
			t.Fatalf("pickup-won inconsistent state: order=%s assign=%s outbox=%d", oStatus, aStatus, outboxCount)
		}
	case errors.Is(pickupErr, orders.ErrRiderNotAssigned) && sweepRevoke == 1:
		if oStatus != string(types.StatusReady) || aStatus != string(types.AssignmentRevoked) || outboxCount != 1 {
			t.Fatalf("revoke-won inconsistent state: order=%s assign=%s outbox=%d", oStatus, aStatus, outboxCount)
		}
	default:
		t.Fatalf("unexpected race outcome: pickupErr=%v sweepRevoke=%d order=%s assign=%s outbox=%d", pickupErr, sweepRevoke, oStatus, aStatus, outboxCount)
	}
}

func TestLeaseSweeper_NilDepsAndRunLoop(t *testing.T) {
	ctx := context.Background()
	var nilSweeper *LeaseSweeper
	if _, err := nilSweeper.SweepOnce(ctx); err == nil {
		t.Fatal("nil sweeper SweepOnce err = nil, want error")
	}
	if _, err := NewLeaseSweeper(nil, nil, nil).SweepOnce(ctx); err == nil {
		t.Fatal("nil deps SweepOnce err = nil, want error")
	}
	var nilStore *LeaseStore
	if _, err := nilStore.ListReadyActiveAssignmentsBatch(ctx, "", 10); err == nil {
		t.Fatal("nil store ListReadyActiveAssignmentsBatch err = nil, want error")
	}
	if _, err := nilStore.RevokeExpiredAssignment(ctx, "a1", "o1", false); err == nil {
		t.Fatal("nil store RevokeExpiredAssignment err = nil, want error")
	}

	env := newOfferTestEnv(t)
	rdb := testutil.Redis(t)
	city := env.seedCity(t, "LeaseRunCity")
	rider := env.seedRider(t, city.cityID, 2, true)
	cleanupRiderRedis(t, rdb, city.cityID, rider)
	trackingStore := platformredis.NewTrackingStore(rdb)
	locStore := platformredis.NewRiderLocationStore(rdb).WithPingTTL(60 * time.Second)
	orderID := env.seedOrder(t, city, "lease-run-1", types.StatusReady)
	assignID := acceptForLeaseTest(t, env, trackingStore, orderID, city.cityID, rider, 15*time.Minute)
	if _, err := locStore.RecordPing(ctx, city.cityID, rider, 12.971, 77.59, time.Now().UTC().Add(-10*time.Minute)); err != nil {
		t.Fatalf("seed stale ping: %v", err)
	}
	t.Cleanup(func() {
		_ = rdb.Del(context.Background(), platformredis.OrdersOfRiderKey(rider), platformredis.OrderGeoKey(orderID)).Err()
	})

	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	sw := NewLeaseSweeper(env.pool, trackingStore, nil).
		WithInterval(30 * time.Millisecond).
		WithLeaseTimeout(240 * time.Second)
	go func() {
		sw.Run(runCtx)
		close(done)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})

	waitForCondition(t, 3*time.Second, "assignment revoked by Run loop", func() bool {
		var status string
		_ = env.pool.QueryRow(ctx, `SELECT status FROM assignments WHERE id = $1`, assignID).Scan(&status)
		return status == string(types.AssignmentRevoked)
	})
}
