package dispatch

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"github.com/jainprakhar845/tomato/internal/config"
	platformredis "github.com/jainprakhar845/tomato/internal/platform/redis"
	"github.com/jainprakhar845/tomato/internal/testutil"
	"github.com/jainprakhar845/tomato/internal/types"
)

func isolatedStreamGroup(t *testing.T) (string, string) {
	t.Helper()
	id := fmt.Sprintf("%d-%d", time.Now().UnixNano(), offerSchemaSeq.Add(1))
	return "dispatch:test:" + id, "workers:test:" + id
}

func xaddJob(t *testing.T, rdb *goredis.Client, stream, orderID, cityID string) {
	t.Helper()
	if err := rdb.XAdd(context.Background(), &goredis.XAddArgs{
		Stream: stream,
		Values: map[string]any{"order_id": orderID, "city_id": cityID},
	}).Err(); err != nil {
		t.Fatalf("xadd %s: %v", stream, err)
	}
}

func seedGeoPing(t *testing.T, rdb *goredis.Client, cityID, riderID string, lat, lng float64) {
	t.Helper()
	loc := platformredis.NewRiderLocationStore(rdb).WithPingTTL(60 * time.Second)
	if _, err := loc.RecordPing(context.Background(), cityID, riderID, lat, lng, time.Now().UTC()); err != nil {
		t.Fatalf("RecordPing rider %s: %v", riderID, err)
	}
	t.Cleanup(func() {
		ctx := context.Background()
		_ = rdb.ZRem(ctx, platformredis.GeoRidersKey(cityID), riderID).Err()
		_ = rdb.Del(ctx, platformredis.PosKey(riderID), platformredis.PingKey(riderID)).Err()
	})
}

func waitForCondition(t *testing.T, timeout time.Duration, desc string, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if fn() {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("timed out after %v waiting for %s", timeout, desc)
}

// R14: the same order enqueued twice and processed concurrently by multiple
// workers yields exactly one offer row total, zero pending messages, and one
// assignment upon accept. (The reconciler portion of R14 belongs to T26.)
func TestDispatch_DuplicateJobs(t *testing.T) {
	env := newOfferTestEnv(t)
	rdb := testutil.Redis(t)
	ctx := context.Background()
	stream, group := isolatedStreamGroup(t)
	t.Cleanup(func() { _ = rdb.Del(context.Background(), stream).Err() })

	city := env.seedCity(t, "R14City")
	riderID := env.seedRider(t, city.cityID, 2, true)
	seedGeoPing(t, rdb, city.cityID, riderID, 12.9710, 77.5910)
	orderID := env.seedOrder(t, city, "r14-dup", types.StatusReady)

	offerSvc := NewOfferService(NewOfferStore(env.pool))
	worker := NewWorker(platformredis.NewDispatchConsumer(rdb), NewWorkerStore(env.pool), offerSvc).
		WithStream(stream).
		WithGroup(group).
		WithWorkerCount(4).
		WithReadBlock(50 * time.Millisecond)
	if err := worker.EnsureGroup(ctx); err != nil {
		t.Fatalf("EnsureGroup: %v", err)
	}

	xaddJob(t, rdb, stream, orderID, city.cityID)
	xaddJob(t, rdb, stream, orderID, city.cityID)

	wCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		worker.Run(wCtx)
		close(done)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})

	waitForCondition(t, 5*time.Second, "both duplicate jobs ACKed and offer created", func() bool {
		pending, err := rdb.XPending(ctx, stream, group).Result()
		if err != nil || pending.Count != 0 {
			return false
		}
		info, err := rdb.XInfoGroups(ctx, stream).Result()
		if err != nil || len(info) != 1 || info[0].EntriesRead < 2 {
			return false
		}
		var offers int
		_ = env.pool.QueryRow(ctx, `SELECT count(*) FROM offers WHERE order_id = $1`, orderID).Scan(&offers)
		return offers == 1
	})

	var totalOffers, offeredCount int
	var offerID string
	if err := env.pool.QueryRow(ctx, `SELECT count(*) FROM offers WHERE order_id = $1`, orderID).Scan(&totalOffers); err != nil {
		t.Fatalf("count total offers: %v", err)
	}
	if err := env.pool.QueryRow(ctx, `SELECT count(*) FROM offers WHERE order_id = $1 AND status = 'OFFERED'`, orderID).Scan(&offeredCount); err != nil {
		t.Fatalf("count offered: %v", err)
	}
	if totalOffers != 1 || offeredCount != 1 {
		t.Fatalf("offers=(total:%d, offered:%d), want (1, 1)", totalOffers, offeredCount)
	}
	if err := env.pool.QueryRow(ctx, `SELECT id FROM offers WHERE order_id = $1`, orderID).Scan(&offerID); err != nil {
		t.Fatalf("fetch offer id: %v", err)
	}
	if _, err := offerSvc.AcceptOffer(ctx, riderID, city.cityID, offerID); err != nil {
		t.Fatalf("AcceptOffer: %v", err)
	}
	var assignments int
	if err := env.pool.QueryRow(ctx, `SELECT count(*) FROM assignments WHERE order_id = $1 AND status = 'ACTIVE'`, orderID).Scan(&assignments); err != nil {
		t.Fatalf("count assignments: %v", err)
	}
	if assignments != 1 {
		t.Fatalf("active assignments = %d, want 1", assignments)
	}
}

func TestDispatchWorker_RadiusFreshnessAndBackoff(t *testing.T) {
	env := newOfferTestEnv(t)
	rdb := testutil.Redis(t)
	ctx := context.Background()
	stream, group := isolatedStreamGroup(t)
	t.Cleanup(func() { _ = rdb.Del(context.Background(), stream).Err() })

	city := env.seedCity(t, "RadiusCity")
	// Restaurant at (12.97, 77.59).
	rStale := env.seedRider(t, city.cityID, 2, true) // 0.1 km, ping deleted
	rFull := env.seedRider(t, city.cityID, 1, true)  // 1.1 km, at capacity
	rTen := env.seedRider(t, city.cityID, 2, true)   // 7.0 km, free
	rOut := env.seedRider(t, city.cityID, 2, true)   // 14.0 km, outside max radius

	seedGeoPing(t, rdb, city.cityID, rStale, 12.971, 77.59)
	if err := rdb.Del(ctx, platformredis.PingKey(rStale)).Err(); err != nil {
		t.Fatalf("delete stale ping: %v", err)
	}
	seedGeoPing(t, rdb, city.cityID, rFull, 12.98, 77.59)
	seedGeoPing(t, rdb, city.cityID, rTen, 13.033, 77.59)
	seedGeoPing(t, rdb, city.cityID, rOut, 13.095, 77.59)

	offerSvc := NewOfferService(NewOfferStore(env.pool))
	// Saturate rFull with a prior active offer so capacity check fails at 5 km.
	fillerOrder := env.seedOrder(t, city, "rf-filler", types.StatusReady)
	if _, err := offerSvc.CreateOffer(ctx, fillerOrder, city.cityID, rFull); err != nil {
		t.Fatalf("occupy rFull: %v", err)
	}

	consumer := platformredis.NewDispatchConsumer(rdb)
	worker := NewWorker(consumer, NewWorkerStore(env.pool), offerSvc).
		WithStream(stream).
		WithGroup(group)
	if err := worker.EnsureGroup(ctx); err != nil {
		t.Fatalf("EnsureGroup: %v", err)
	}

	// Q4: rStale is skipped (no ping), rFull is skipped (at capacity), so
	// worker falls through from 5 km to 10 km and offers rTen.
	orderFallthrough := env.seedOrder(t, city, "rf-fallthrough", types.StatusReady)
	if err := worker.ProcessJob(ctx, platformredis.DispatchJob{MessageID: "1-0", OrderID: orderFallthrough, CityID: city.cityID}); err != nil {
		t.Fatalf("ProcessJob fallthrough: %v", err)
	}
	var offeredRider string
	if err := env.pool.QueryRow(ctx, `SELECT rider_id FROM offers WHERE order_id = $1`, orderFallthrough).Scan(&offeredRider); err != nil {
		t.Fatalf("read offered rider: %v", err)
	}
	if offeredRider != rTen {
		t.Fatalf("offered rider = %s, want rTen=%s", offeredRider, rTen)
	}

	// Now only rOut (>10 km) has capacity; order must not be offered and
	// dispatch_state backs off 5s -> 10s -> 20s -> 30s (starting even with no
	// pre-existing dispatch_state row).
	var orderNoRider string
	if err := env.pool.QueryRow(ctx, `
INSERT INTO orders (
  city_id, restaurant_id, customer_id, idempotency_key, request_hash,
  status, total, delivery_lat, delivery_lng, payment_due_at
) VALUES ($1, $2, $3, 'rf-norider', 'hash', 'READY', 40, 12.97, 77.59, now() + interval '15 minutes')
RETURNING id`, city.cityID, city.restaurantID, city.customerID).Scan(&orderNoRider); err != nil {
		t.Fatalf("seed direct-sql READY order: %v", err)
	}
	// Occupy rTen's remaining slot (it already holds orderFallthrough) so no
	// rider within 10 km is available.
	fillerOrder2 := env.seedOrder(t, city, "rf-filler-2", types.StatusReady)
	if _, err := offerSvc.CreateOffer(ctx, fillerOrder2, city.cityID, rTen); err != nil {
		t.Fatalf("occupy rTen: %v", err)
	}

	wantBackoff := []float64{5, 10, 20, 30}
	for i, wantSec := range wantBackoff {
		if err := worker.ProcessJob(ctx, platformredis.DispatchJob{MessageID: fmt.Sprintf("%d-0", i+2), OrderID: orderNoRider, CityID: city.cityID}); err != nil {
			t.Fatalf("defer round %d: %v", i+1, err)
		}
		var (
			attempt int
			delta   float64
		)
		if err := env.pool.QueryRow(ctx, `
SELECT attempt, EXTRACT(EPOCH FROM (next_attempt_at - now()))
FROM dispatch_state
WHERE order_id = $1`, orderNoRider).Scan(&attempt, &delta); err != nil {
			t.Fatalf("read dispatch_state round %d: %v", i+1, err)
		}
		if attempt != i+1 {
			t.Fatalf("round %d: attempt = %d, want %d", i+1, attempt, i+1)
		}
		if delta < wantSec-2 || delta > wantSec+2 {
			t.Fatalf("round %d: next_attempt_at delta = %.2fs, want ~%.0fs", i+1, delta, wantSec)
		}
	}
	var noRiderOffers int
	if err := env.pool.QueryRow(ctx, `SELECT count(*) FROM offers WHERE order_id = $1`, orderNoRider).Scan(&noRiderOffers); err != nil {
		t.Fatalf("count offers for orderNoRider: %v", err)
	}
	if noRiderOffers != 0 {
		t.Fatalf("offers for order with only >10km rider = %d, want 0", noRiderOffers)
	}
}

// Note: R19 (TestMultiCity_Isolation) belongs to T27.
func TestDispatchWorker_CityIsolation(t *testing.T) {
	env := newOfferTestEnv(t)
	rdb := testutil.Redis(t)
	ctx := context.Background()
	stream, group := isolatedStreamGroup(t)
	t.Cleanup(func() { _ = rdb.Del(context.Background(), stream).Err() })

	cityA := env.seedCity(t, "WorkerCityA")
	cityB := env.seedCity(t, "WorkerCityB")
	riderB := env.seedRider(t, cityB.cityID, 2, true)
	// Same coordinates as cityA's restaurant, but in cityB.
	seedGeoPing(t, rdb, cityB.cityID, riderB, 12.97, 77.59)
	orderA := env.seedOrder(t, cityA, "ci-order-a", types.StatusReady)

	offerSvc := NewOfferService(NewOfferStore(env.pool))
	worker := NewWorker(platformredis.NewDispatchConsumer(rdb), NewWorkerStore(env.pool), offerSvc).
		WithStream(stream).
		WithGroup(group)
	if err := worker.EnsureGroup(ctx); err != nil {
		t.Fatalf("EnsureGroup: %v", err)
	}

	// Normal job for cityA never sees cityB's rider.
	if err := worker.ProcessJob(ctx, platformredis.DispatchJob{MessageID: "1-0", OrderID: orderA, CityID: cityA.cityID}); err != nil {
		t.Fatalf("ProcessJob cityA: %v", err)
	}
	var offers int
	if err := env.pool.QueryRow(ctx, `SELECT count(*) FROM offers WHERE order_id = $1`, orderA).Scan(&offers); err != nil {
		t.Fatalf("count offers: %v", err)
	}
	if offers != 0 {
		t.Fatalf("cityA order received %d offer(s) from cityB", offers)
	}

	// Forged city_id on the stream is ACKed without creating an offer.
	xaddJob(t, rdb, stream, orderA, cityB.cityID)
	jobs, err := platformredis.NewDispatchConsumer(rdb).ReadJobs(ctx, stream, group, "c-0", 1, 50*time.Millisecond)
	if err != nil || len(jobs) != 1 {
		t.Fatalf("read forged job = (%#v, %v), want 1", jobs, err)
	}
	if err := worker.ProcessJob(ctx, jobs[0]); err != nil {
		t.Fatalf("ProcessJob forged city: %v", err)
	}
	pending, err := rdb.XPending(ctx, stream, group).Result()
	if err != nil || pending.Count != 0 {
		t.Fatalf("forged job pending = (%#v, %v), want 0", pending, err)
	}
	if err := env.pool.QueryRow(ctx, `SELECT count(*) FROM offers WHERE order_id = $1`, orderA).Scan(&offers); err != nil {
		t.Fatalf("count offers after forged job: %v", err)
	}
	if offers != 0 {
		t.Fatalf("forged job created %d offer(s), want 0", offers)
	}
}

func TestDispatchWorker_PoisonAndStaleJobsAcked(t *testing.T) {
	env := newOfferTestEnv(t)
	rdb := testutil.Redis(t)
	ctx := context.Background()
	stream, group := isolatedStreamGroup(t)
	t.Cleanup(func() { _ = rdb.Del(context.Background(), stream).Err() })

	city := env.seedCity(t, "PoisonCity")
	rider := env.seedRider(t, city.cityID, 2, true)
	seedGeoPing(t, rdb, city.cityID, rider, 12.97, 77.59)
	orderAccepted := env.seedOrder(t, city, "ps-accepted", types.StatusAccepted)
	orderOffered := env.seedOrder(t, city, "ps-offered", types.StatusReady)
	_ = env.insertOfferDirect(t, orderOffered, rider, types.OfferOffered, 30*time.Second, nil)

	offerSvc := NewOfferService(NewOfferStore(env.pool))
	consumer := platformredis.NewDispatchConsumer(rdb)
	worker := NewWorker(consumer, NewWorkerStore(env.pool), offerSvc).
		WithStream(stream).
		WithGroup(group)
	if err := worker.EnsureGroup(ctx); err != nil {
		t.Fatalf("EnsureGroup: %v", err)
	}

	cases := []platformredis.DispatchJob{
		{OrderID: "order-12345", CityID: "city-12345"}, // non-UUID poison (must not hit 22P02)
		{OrderID: "", CityID: city.cityID},
		{OrderID: orderAccepted, CityID: "not-a-uuid"},
		{OrderID: "99999999-9999-4999-8999-999999999999", CityID: city.cityID}, // missing order
		{OrderID: orderAccepted, CityID: city.cityID},                          // non-READY
		{OrderID: orderOffered, CityID: city.cityID},                           // already has active offer
	}
	for _, tc := range cases {
		xaddJob(t, rdb, stream, tc.OrderID, tc.CityID)
		jobs, err := consumer.ReadJobs(ctx, stream, group, "c-0", 1, 50*time.Millisecond)
		if err != nil || len(jobs) != 1 {
			t.Fatalf("read job %#v: (%#v, %v)", tc, jobs, err)
		}
		if err := worker.ProcessJob(ctx, jobs[0]); err != nil {
			t.Fatalf("ProcessJob %#v err = %v, want nil (ACKed)", tc, err)
		}
	}

	pending, err := rdb.XPending(ctx, stream, group).Result()
	if err != nil || pending.Count != 0 {
		t.Fatalf("pending count after poison/stale jobs = (%#v, %v), want 0", pending, err)
	}
}

type failingSnapshotStore struct {
	err error
}

func (f failingSnapshotStore) LoadDispatchSnapshot(context.Context, string) (OrderDispatchSnapshot, error) {
	return OrderDispatchSnapshot{}, f.err
}

func (f failingSnapshotStore) LoadCooldownRiders(context.Context, string, time.Duration) (map[string]struct{}, error) {
	return nil, f.err
}

func (f failingSnapshotStore) DeferOrder(context.Context, string) error {
	return f.err
}

func TestDispatchWorker_TransientErrorLeavesPending(t *testing.T) {
	rdb := testutil.Redis(t)
	ctx := context.Background()
	stream, group := isolatedStreamGroup(t)
	t.Cleanup(func() { _ = rdb.Del(context.Background(), stream).Err() })

	consumer := platformredis.NewDispatchConsumer(rdb)
	worker := NewWorker(consumer, failingSnapshotStore{err: errors.New("db timeout")}, nil)
	worker.offers = &stubOfferCreator{}
	worker = worker.WithStream(stream).WithGroup(group)
	if err := worker.EnsureGroup(ctx); err != nil {
		t.Fatalf("EnsureGroup: %v", err)
	}

	xaddJob(t, rdb, stream, "11111111-1111-4111-8111-111111111111", "22222222-2222-4222-8222-222222222222")
	jobs, err := consumer.ReadJobs(ctx, stream, group, "c-0", 1, 50*time.Millisecond)
	if err != nil || len(jobs) != 1 {
		t.Fatalf("ReadJobs = (%#v, %v)", jobs, err)
	}
	if err := worker.ProcessJob(ctx, jobs[0]); err == nil {
		t.Fatalf("expected error on transient DB failure")
	}
	pending, err := rdb.XPending(ctx, stream, group).Result()
	if err != nil || pending.Count != 1 {
		t.Fatalf("pending count = (%#v, %v), want 1 (left in PEL)", pending, err)
	}
}

type stubOfferCreator struct{}

func (s *stubOfferCreator) CreateOffer(context.Context, string, string, string) (types.Offer, error) {
	return types.Offer{}, errors.New("unexpected call")
}

func TestDispatchWorker_NoGroupRecovery(t *testing.T) {
	env := newOfferTestEnv(t)
	rdb := testutil.Redis(t)
	ctx := context.Background()
	stream, group := isolatedStreamGroup(t)
	t.Cleanup(func() { _ = rdb.Del(context.Background(), stream).Err() })

	city := env.seedCity(t, "NoGroupCity")
	rider := env.seedRider(t, city.cityID, 2, true)
	seedGeoPing(t, rdb, city.cityID, rider, 12.97, 77.59)
	orderID := env.seedOrder(t, city, "ng-1", types.StatusReady)

	offerSvc := NewOfferService(NewOfferStore(env.pool))
	worker := NewWorker(platformredis.NewDispatchConsumer(rdb), NewWorkerStore(env.pool), offerSvc).
		WithStream(stream).
		WithGroup(group).
		WithWorkerCount(1).
		WithReadBlock(40 * time.Millisecond).
		WithErrorBackoff(20 * time.Millisecond)
	if err := worker.EnsureGroup(ctx); err != nil {
		t.Fatalf("EnsureGroup: %v", err)
	}

	wCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		worker.Run(wCtx)
		close(done)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})

	// Destroy only the consumer group (keeping ping: and GEO intact).
	if err := rdb.XGroupDestroy(ctx, stream, group).Err(); err != nil {
		t.Fatalf("XGroupDestroy: %v", err)
	}
	time.Sleep(120 * time.Millisecond)
	xaddJob(t, rdb, stream, orderID, city.cityID)

	waitForCondition(t, 5*time.Second, "worker recreates group and creates offer", func() bool {
		var count int
		_ = env.pool.QueryRow(ctx, `SELECT count(*) FROM offers WHERE order_id = $1 AND rider_id = $2`, orderID, rider).Scan(&count)
		return count == 1
	})
}

type errorCountingQueue struct {
	mu    sync.Mutex
	reads int
}

func (q *errorCountingQueue) EnsureGroup(context.Context, string, string) error { return nil }
func (q *errorCountingQueue) ReadJobs(context.Context, string, string, string, int64, time.Duration) ([]platformredis.DispatchJob, error) {
	q.mu.Lock()
	q.reads++
	q.mu.Unlock()
	return nil, errors.New("connection refused")
}
func (q *errorCountingQueue) ReclaimJobs(context.Context, string, string, string, string, time.Duration, int64) ([]platformredis.DispatchJob, string, error) {
	return nil, "0-0", nil
}
func (q *errorCountingQueue) Ack(context.Context, string, string, string) error { return nil }
func (q *errorCountingQueue) SearchNearbyRiders(context.Context, string, float64, float64, float64) ([]string, error) {
	return nil, nil
}
func (q *errorCountingQueue) FilterFreshRiders(context.Context, []string) ([]string, error) {
	return nil, nil
}

func TestDispatchWorker_DefaultsAndErrorBackoff(t *testing.T) {
	q := &errorCountingQueue{}
	w := NewWorker(q, failingSnapshotStore{}, &stubOfferCreator{})
	if w.stream != platformredis.DispatchReadyStream || w.group != platformredis.DispatchConsumerGroup {
		t.Fatalf("defaults = (%s, %s), want (%s, %s)", w.stream, w.group, platformredis.DispatchReadyStream, platformredis.DispatchConsumerGroup)
	}
	if w.cooldown != DefaultOfferRetryCooldown {
		t.Fatalf("default cooldown = %v, want %v", w.cooldown, DefaultOfferRetryCooldown)
	}
	w.WithCooldown(-1 * time.Second)
	if w.cooldown != DefaultOfferRetryCooldown {
		t.Fatalf("negative cooldown modified value to %v", w.cooldown)
	}
	w.WithCooldown(0)
	if w.cooldown != 0 {
		t.Fatalf("zero cooldown = %v, want 0", w.cooldown)
	}

	w.WithWorkerCount(1).WithErrorBackoff(80 * time.Millisecond)
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	w.Run(ctx)

	q.mu.Lock()
	reads := q.reads
	q.mu.Unlock()
	if reads < 1 || reads > 5 {
		t.Fatalf("read attempts in 200ms with 80ms backoff = %d, expected bounded retries (no hot spin)", reads)
	}
}

// R18: with one rider nearby whose offer expires, no new offer is created
// during OFFER_RETRY_COOLDOWN_SECONDS (the order is deferred), and a new offer
// is created once the cooldown has elapsed.
func TestOffer_CooldownReoffer(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://unused:unused@localhost:5432/unused")
	t.Setenv("JWT_SECRET", "test-secret")
	t.Setenv("OFFER_RETRY_COOLDOWN_SECONDS", "1")
	cfg, err := config.Load()
	if err != nil {
		t.Fatalf("config.Load: %v", err)
	}
	if cfg.OfferRetryCooldown != time.Second {
		t.Fatalf("cfg.OfferRetryCooldown = %v, want 1s", cfg.OfferRetryCooldown)
	}

	env := newOfferTestEnv(t)
	rdb := testutil.Redis(t)
	ctx := context.Background()
	stream, group := isolatedStreamGroup(t)
	t.Cleanup(func() { _ = rdb.Del(context.Background(), stream).Err() })

	city := env.seedCity(t, "R18City")
	rider := env.seedRider(t, city.cityID, 2, true)
	seedGeoPing(t, rdb, city.cityID, rider, 12.971, 77.59)
	orderID := env.seedOrder(t, city, "r18-order", types.StatusReady)

	offerSvc := NewOfferService(NewOfferStore(env.pool)).WithOfferTTL(200 * time.Millisecond)
	offer1, err := offerSvc.CreateOffer(ctx, orderID, city.cityID, rider)
	if err != nil {
		t.Fatalf("CreateOffer offer1: %v", err)
	}
	waitForCondition(t, 3*time.Second, "offer1 expired by DB clock", func() bool {
		var expired bool
		_ = env.pool.QueryRow(ctx, `SELECT expires_at <= now() FROM offers WHERE id = $1`, offer1.ID).Scan(&expired)
		return expired
	})

	enq := &fakeEnqueuer{}
	expired, err := NewOfferExpirySweeper(env.pool, enq).SweepOnce(ctx)
	if err != nil || expired != 1 {
		t.Fatalf("SweepOnce = (%d, %v), want (1, nil)", expired, err)
	}

	consumer := platformredis.NewDispatchConsumer(rdb)
	worker := NewWorker(consumer, NewWorkerStore(env.pool), offerSvc).
		WithStream(stream).
		WithGroup(group).
		WithCooldown(cfg.OfferRetryCooldown)
	if err := worker.EnsureGroup(ctx); err != nil {
		t.Fatalf("EnsureGroup: %v", err)
	}

	// During cooldown: no new offer, order deferred.
	xaddJob(t, rdb, stream, orderID, city.cityID)
	jobs, err := consumer.ReadJobs(ctx, stream, group, "c-0", 1, 50*time.Millisecond)
	if err != nil || len(jobs) != 1 {
		t.Fatalf("ReadJobs during cooldown = (%#v, %v)", jobs, err)
	}
	if err := worker.ProcessJob(ctx, jobs[0]); err != nil {
		t.Fatalf("ProcessJob during cooldown: %v", err)
	}
	var totalOffers, attempt int
	if err := env.pool.QueryRow(ctx, `SELECT count(*) FROM offers WHERE order_id = $1`, orderID).Scan(&totalOffers); err != nil {
		t.Fatalf("count offers during cooldown: %v", err)
	}
	if err := env.pool.QueryRow(ctx, `SELECT attempt FROM dispatch_state WHERE order_id = $1`, orderID).Scan(&attempt); err != nil {
		t.Fatalf("read dispatch_state attempt: %v", err)
	}
	if totalOffers != 1 || attempt != 1 {
		t.Fatalf("during cooldown: offers=%d attempt=%d, want (1, 1)", totalOffers, attempt)
	}

	// After cooldown elapses: the same rider receives a new OFFERED offer.
	waitForCondition(t, 4*time.Second, "cooldown elapsed in Postgres", func() bool {
		var elapsed bool
		_ = env.pool.QueryRow(ctx, `
SELECT ended_at <= now() - make_interval(secs => $2)
FROM offers WHERE id = $1`, offer1.ID, cfg.OfferRetryCooldown.Seconds()).Scan(&elapsed)
		return elapsed
	})
	xaddJob(t, rdb, stream, orderID, city.cityID)
	jobs, err = consumer.ReadJobs(ctx, stream, group, "c-0", 1, 50*time.Millisecond)
	if err != nil || len(jobs) != 1 {
		t.Fatalf("ReadJobs after cooldown = (%#v, %v)", jobs, err)
	}
	if err := worker.ProcessJob(ctx, jobs[0]); err != nil {
		t.Fatalf("ProcessJob after cooldown: %v", err)
	}
	var activeOffers int
	var newOfferID string
	if err := env.pool.QueryRow(ctx, `SELECT count(*) FROM offers WHERE order_id = $1 AND status = 'OFFERED'`, orderID).Scan(&activeOffers); err != nil {
		t.Fatalf("count active offers after cooldown: %v", err)
	}
	if activeOffers != 1 {
		t.Fatalf("active offers after cooldown = %d, want 1", activeOffers)
	}
	if err := env.pool.QueryRow(ctx, `SELECT id FROM offers WHERE order_id = $1 AND status = 'OFFERED'`, orderID).Scan(&newOfferID); err != nil {
		t.Fatalf("fetch new offer id: %v", err)
	}
	if newOfferID == offer1.ID {
		t.Fatalf("expected new offer row after cooldown, got original %s", offer1.ID)
	}
}

func TestDispatchWorker_CooldownPrecedenceAndIsolation(t *testing.T) {
	env := newOfferTestEnv(t)
	ctx := context.Background()
	city := env.seedCity(t, "CooldownPrecCity")

	orderA := env.seedOrder(t, city, "cp-order-a", types.StatusReady)
	orderB := env.seedOrder(t, city, "cp-order-b", types.StatusReady)

	rExpThenCap := env.seedRider(t, city.cityID, 2, true)
	rCapThenExp := env.seedRider(t, city.cityID, 2, true)
	rRevAssign := env.seedRider(t, city.cityID, 2, true)
	rRevThenDone := env.seedRider(t, city.cityID, 2, true)
	rDoneAssign := env.seedRider(t, city.cityID, 2, true)
	rOldExp := env.seedRider(t, city.cityID, 2, true)

	insertOfferEndedAt := func(orderID, riderID string, status types.OfferStatus, reason *types.RevokeReason, ago time.Duration) {
		t.Helper()
		var reasonVal any
		if reason != nil {
			reasonVal = string(*reason)
		}
		if _, err := env.pool.Exec(ctx, `
INSERT INTO offers (order_id, rider_id, status, revoke_reason, expires_at, ended_at)
VALUES ($1, $2, $3, $4, now() - make_interval(secs => $5), now() - make_interval(secs => $5))`,
			orderID, riderID, string(status), reasonVal, ago.Seconds()); err != nil {
			t.Fatalf("insert offer (%s, %s): %v", riderID, status, err)
		}
	}
	insertAssignmentEndedAt := func(orderID, riderID string, status types.AssignmentStatus, token int64, ago time.Duration) {
		t.Helper()
		if _, err := env.pool.Exec(ctx, `
INSERT INTO assignments (order_id, rider_id, fencing_token, status, lease_expires_at, ended_at)
VALUES ($1, $2, $3, $4, now() + interval '15 minutes', now() - make_interval(secs => $5))`,
			orderID, riderID, token, string(status), ago.Seconds()); err != nil {
			t.Fatalf("insert assignment (%s, %s): %v", riderID, status, err)
		}
	}

	capReason := types.RevokeCapacity
	// Older EXPIRED overridden by newer REVOKED(CAPACITY) -> eligible.
	insertOfferEndedAt(orderA, rExpThenCap, types.OfferExpired, nil, 15*time.Second)
	insertOfferEndedAt(orderA, rExpThenCap, types.OfferRevoked, &capReason, 5*time.Second)

	// Older REVOKED(CAPACITY) overridden by newer EXPIRED -> blocked.
	insertOfferEndedAt(orderA, rCapThenExp, types.OfferRevoked, &capReason, 15*time.Second)
	insertOfferEndedAt(orderA, rCapThenExp, types.OfferExpired, nil, 5*time.Second)

	// Recent REVOKED assignment -> blocked.
	insertAssignmentEndedAt(orderA, rRevAssign, types.AssignmentRevoked, 1, 5*time.Second)

	// Older REVOKED assignment overridden by newer COMPLETED assignment -> eligible.
	insertAssignmentEndedAt(orderA, rRevThenDone, types.AssignmentRevoked, 1, 15*time.Second)
	insertAssignmentEndedAt(orderA, rRevThenDone, types.AssignmentCompleted, 2, 5*time.Second)

	// COMPLETED assignment only -> eligible.
	insertAssignmentEndedAt(orderA, rDoneAssign, types.AssignmentCompleted, 1, 5*time.Second)

	// EXPIRED offer older than cooldown -> eligible.
	insertOfferEndedAt(orderA, rOldExp, types.OfferExpired, nil, 120*time.Second)

	store := NewWorkerStore(env.pool)
	blockedA, err := store.LoadCooldownRiders(ctx, orderA, 90*time.Second)
	if err != nil {
		t.Fatalf("LoadCooldownRiders orderA: %v", err)
	}
	if len(blockedA) != 2 {
		t.Fatalf("blockedA = %v, want exactly {rCapThenExp=%s, rRevAssign=%s}", blockedA, rCapThenExp, rRevAssign)
	}
	if _, ok := blockedA[rCapThenExp]; !ok {
		t.Fatalf("expected rCapThenExp=%s in blockedA=%v", rCapThenExp, blockedA)
	}
	if _, ok := blockedA[rRevAssign]; !ok {
		t.Fatalf("expected rRevAssign=%s in blockedA=%v", rRevAssign, blockedA)
	}

	// Cross-order isolation: orderB has no history, so nothing is blocked.
	blockedB, err := store.LoadCooldownRiders(ctx, orderB, 90*time.Second)
	if err != nil {
		t.Fatalf("LoadCooldownRiders orderB: %v", err)
	}
	if len(blockedB) != 0 {
		t.Fatalf("blockedB = %v, want empty", blockedB)
	}

	// Zero cooldown short-circuits without blocking anyone.
	disabled, err := store.LoadCooldownRiders(ctx, orderA, 0)
	if err != nil || disabled != nil {
		t.Fatalf("LoadCooldownRiders cooldown=0 = (%v, %v), want (nil, nil)", disabled, err)
	}
}

type countingSnapshotStore struct {
	base          dispatchSnapshotStore
	cooldownErr   error
	cooldownCalls int
}

func (c *countingSnapshotStore) LoadDispatchSnapshot(ctx context.Context, orderID string) (OrderDispatchSnapshot, error) {
	return c.base.LoadDispatchSnapshot(ctx, orderID)
}

func (c *countingSnapshotStore) LoadCooldownRiders(ctx context.Context, orderID string, cooldown time.Duration) (map[string]struct{}, error) {
	c.cooldownCalls++
	if c.cooldownErr != nil {
		return nil, c.cooldownErr
	}
	return c.base.LoadCooldownRiders(ctx, orderID, cooldown)
}

func (c *countingSnapshotStore) DeferOrder(ctx context.Context, orderID string) error {
	return c.base.DeferOrder(ctx, orderID)
}

func TestDispatchWorker_CooldownSharedAcrossRadiiAndErrorLeavesPending(t *testing.T) {
	env := newOfferTestEnv(t)
	rdb := testutil.Redis(t)
	ctx := context.Background()
	stream, group := isolatedStreamGroup(t)
	t.Cleanup(func() { _ = rdb.Del(context.Background(), stream).Err() })

	city := env.seedCity(t, "CooldownRadiiCity")
	rNear := env.seedRider(t, city.cityID, 2, true) // 1.1 km (in cooldown)
	rTen := env.seedRider(t, city.cityID, 2, true)  // 7.0 km (eligible)
	seedGeoPing(t, rdb, city.cityID, rNear, 12.98, 77.59)
	seedGeoPing(t, rdb, city.cityID, rTen, 13.033, 77.59)

	orderID := env.seedOrder(t, city, "cr-1", types.StatusReady)
	if _, err := env.pool.Exec(ctx, `
INSERT INTO offers (order_id, rider_id, status, expires_at, ended_at)
VALUES ($1, $2, 'EXPIRED', now() - interval '5 seconds', now() - interval '5 seconds')`,
		orderID, rNear); err != nil {
		t.Fatalf("seed expired offer for rNear: %v", err)
	}

	consumer := platformredis.NewDispatchConsumer(rdb)
	offerSvc := NewOfferService(NewOfferStore(env.pool))
	baseStore := NewWorkerStore(env.pool)

	// 1. Transient cooldown DB error leaves stream job pending.
	errStore := &countingSnapshotStore{base: baseStore, cooldownErr: errors.New("cooldown db down")}
	errWorker := NewWorker(consumer, errStore, offerSvc).
		WithStream(stream).
		WithGroup(group).
		WithCooldown(90 * time.Second)
	if err := errWorker.EnsureGroup(ctx); err != nil {
		t.Fatalf("EnsureGroup: %v", err)
	}
	xaddJob(t, rdb, stream, orderID, city.cityID)
	jobs, err := consumer.ReadJobs(ctx, stream, group, "c-0", 1, 50*time.Millisecond)
	if err != nil || len(jobs) != 1 {
		t.Fatalf("ReadJobs = (%#v, %v)", jobs, err)
	}
	if err := errWorker.ProcessJob(ctx, jobs[0]); err == nil {
		t.Fatal("expected error when LoadCooldownRiders fails")
	}
	pending, err := rdb.XPending(ctx, stream, group).Result()
	if err != nil || pending.Count != 1 {
		t.Fatalf("pending count after cooldown error = (%#v, %v), want 1", pending, err)
	}

	// 2. Shared cooldown snapshot: 5 km skips rNear, 10 km reuses snapshot and offers rTen.
	okStore := &countingSnapshotStore{base: baseStore}
	okWorker := NewWorker(consumer, okStore, offerSvc).
		WithStream(stream).
		WithGroup(group).
		WithCooldown(90 * time.Second)
	if err := okWorker.ProcessJob(ctx, jobs[0]); err != nil {
		t.Fatalf("ProcessJob with shared cooldown: %v", err)
	}
	if okStore.cooldownCalls != 1 {
		t.Fatalf("LoadCooldownRiders calls = %d, want 1 (shared across 5 km and 10 km)", okStore.cooldownCalls)
	}
	var offeredRider string
	if err := env.pool.QueryRow(ctx, `SELECT rider_id FROM offers WHERE order_id = $1 AND status = 'OFFERED'`, orderID).Scan(&offeredRider); err != nil {
		t.Fatalf("read active offer: %v", err)
	}
	if offeredRider != rTen {
		t.Fatalf("offered rider = %s, want rTen=%s", offeredRider, rTen)
	}
	pending, err = rdb.XPending(ctx, stream, group).Result()
	if err != nil || pending.Count != 0 {
		t.Fatalf("pending count after success = (%#v, %v), want 0", pending, err)
	}

	// 3. WithCooldown(0) disables cooldown queries entirely.
	order2 := env.seedOrder(t, city, "cr-2", types.StatusReady)
	if _, err := env.pool.Exec(ctx, `
INSERT INTO offers (order_id, rider_id, status, expires_at, ended_at)
VALUES ($1, $2, 'EXPIRED', now() - interval '5 seconds', now() - interval '5 seconds')`,
		order2, rNear); err != nil {
		t.Fatalf("seed expired offer for order2: %v", err)
	}
	zeroStore := &countingSnapshotStore{base: baseStore}
	zeroWorker := NewWorker(consumer, zeroStore, offerSvc).
		WithStream(stream).
		WithGroup(group).
		WithCooldown(0)
	if err := zeroWorker.ProcessJob(ctx, platformredis.DispatchJob{MessageID: "9-0", OrderID: order2, CityID: city.cityID}); err != nil {
		t.Fatalf("ProcessJob cooldown=0: %v", err)
	}
	if zeroStore.cooldownCalls != 0 {
		t.Fatalf("LoadCooldownRiders calls with cooldown=0 = %d, want 0", zeroStore.cooldownCalls)
	}
	var offeredRider2 string
	if err := env.pool.QueryRow(ctx, `SELECT rider_id FROM offers WHERE order_id = $1 AND status = 'OFFERED'`, order2).Scan(&offeredRider2); err != nil {
		t.Fatalf("read order2 active offer: %v", err)
	}
	if offeredRider2 != rNear {
		t.Fatalf("order2 offered rider = %s, want rNear=%s", offeredRider2, rNear)
	}
}

// R32: a consumer reads a dispatch job and stops without ACKing; after
// XAUTOCLAIM_MIN_IDLE_MS elapses, ReclaimOnce reclaims the message via
// XAUTOCLAIM, replays ProcessJob, offers the order (which can then be
// accepted), and ACKs the message with zero pending entries remaining.
func TestWorkerCrash_PELReclaim(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://unused:unused@localhost:5432/unused")
	t.Setenv("JWT_SECRET", "test-secret")
	t.Setenv("XAUTOCLAIM_MIN_IDLE_MS", "50")
	cfg, err := config.Load()
	if err != nil {
		t.Fatalf("config.Load: %v", err)
	}

	env := newOfferTestEnv(t)
	rdb := testutil.Redis(t)
	ctx := context.Background()
	stream, group := isolatedStreamGroup(t)
	t.Cleanup(func() { _ = rdb.Del(context.Background(), stream).Err() })

	city := env.seedCity(t, "R32City")
	rider := env.seedRider(t, city.cityID, 2, true)
	seedGeoPing(t, rdb, city.cityID, rider, 12.971, 77.59)
	orderID := env.seedOrder(t, city, "r32-pel", types.StatusReady)

	consumer := platformredis.NewDispatchConsumer(rdb)
	offerSvc := NewOfferService(NewOfferStore(env.pool))
	worker := NewWorker(consumer, NewWorkerStore(env.pool), offerSvc).
		WithStream(stream).
		WithGroup(group).
		WithReclaimMinIdle(cfg.XAutoclaimMinIdle)
	if err := worker.EnsureGroup(ctx); err != nil {
		t.Fatalf("EnsureGroup: %v", err)
	}

	// Simulate a crashed consumer: it reads the job and never ACKs.
	xaddJob(t, rdb, stream, orderID, city.cityID)
	read, err := consumer.ReadJobs(ctx, stream, group, "crashed-consumer", 1, 50*time.Millisecond)
	if err != nil || len(read) != 1 {
		t.Fatalf("ReadJobs = (%+v, %v), want 1", read, err)
	}

	// Before minIdle: ReclaimOnce must leave the job pending with the original consumer.
	earlyWorker := NewWorker(consumer, NewWorkerStore(env.pool), offerSvc).
		WithStream(stream).
		WithGroup(group).
		WithReclaimMinIdle(10 * time.Second)
	n, err := earlyWorker.ReclaimOnce(ctx)
	if err != nil || n != 0 {
		t.Fatalf("early ReclaimOnce = (%d, %v), want (0, nil)", n, err)
	}

	time.Sleep(80 * time.Millisecond)
	n, err = worker.ReclaimOnce(ctx)
	if err != nil {
		t.Fatalf("ReclaimOnce: %v", err)
	}
	if n != 1 {
		t.Fatalf("ReclaimOnce reclaimed = %d, want 1", n)
	}

	pending, err := rdb.XPending(ctx, stream, group).Result()
	if err != nil || pending.Count != 0 {
		t.Fatalf("pending after reclaim = (%+v, %v), want 0", pending, err)
	}

	var offerID string
	if err := env.pool.QueryRow(ctx, `SELECT id FROM offers WHERE order_id = $1 AND status = 'OFFERED'`, orderID).Scan(&offerID); err != nil {
		t.Fatalf("read offer after reclaim: %v", err)
	}
	if _, err := offerSvc.AcceptOffer(ctx, rider, city.cityID, offerID); err != nil {
		t.Fatalf("AcceptOffer after reclaim: %v", err)
	}
	var active int
	if err := env.pool.QueryRow(ctx, `SELECT count(*) FROM assignments WHERE order_id = $1 AND status = 'ACTIVE'`, orderID).Scan(&active); err != nil {
		t.Fatalf("count active assignments: %v", err)
	}
	if active != 1 {
		t.Fatalf("active assignments = %d, want 1", active)
	}
}

type scriptedReclaimQueue struct {
	mu    sync.Mutex
	calls []string
	pages []struct {
		jobs []platformredis.DispatchJob
		next string
		err  error
	}
	ensuredCount int
	acked        []string
}

func (q *scriptedReclaimQueue) EnsureGroup(context.Context, string, string) error {
	q.mu.Lock()
	q.ensuredCount++
	q.mu.Unlock()
	return nil
}

func (q *scriptedReclaimQueue) ReadJobs(context.Context, string, string, string, int64, time.Duration) ([]platformredis.DispatchJob, error) {
	return nil, nil
}

func (q *scriptedReclaimQueue) ReclaimJobs(_ context.Context, _, _, _, start string, _ time.Duration, _ int64) ([]platformredis.DispatchJob, string, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.calls = append(q.calls, start)
	idx := len(q.calls) - 1
	if idx >= len(q.pages) {
		return nil, "0-0", nil
	}
	p := q.pages[idx]
	return p.jobs, p.next, p.err
}

func (q *scriptedReclaimQueue) Ack(_ context.Context, _, _, msgID string) error {
	q.mu.Lock()
	q.acked = append(q.acked, msgID)
	q.mu.Unlock()
	return nil
}

func (q *scriptedReclaimQueue) SearchNearbyRiders(context.Context, string, float64, float64, float64) ([]string, error) {
	return nil, nil
}

func (q *scriptedReclaimQueue) FilterFreshRiders(context.Context, []string) ([]string, error) {
	return nil, nil
}

func TestWorker_ReclaimOnceFailureCasesAndRunReclaimer(t *testing.T) {
	ctx := context.Background()

	// 1. Nil deps return error.
	var nilWorker *Worker
	if _, err := nilWorker.ReclaimOnce(ctx); err == nil {
		t.Fatal("nil worker ReclaimOnce err = nil, want error")
	}

	// 2. Empty batch with non-zero cursor continues scanning; transient error
	// on one reclaimed job returns error without halting later poison job ACK.
	dbErr := errors.New("transient db error")
	q := &scriptedReclaimQueue{
		pages: []struct {
			jobs []platformredis.DispatchJob
			next string
			err  error
		}{
			{jobs: nil, next: "100-0"},
			{
				jobs: []platformredis.DispatchJob{
					{MessageID: "101-0", OrderID: "11111111-1111-4111-8111-111111111111", CityID: "22222222-2222-4222-8222-222222222222"},
					{MessageID: "102-0", OrderID: "not-a-uuid", CityID: "bad"},
				},
				next: "0-0",
			},
		},
	}
	w := NewWorker(q, failingSnapshotStore{err: dbErr}, &stubOfferCreator{})
	reclaimed, err := w.ReclaimOnce(ctx)
	if reclaimed != 2 || !errors.Is(err, dbErr) {
		t.Fatalf("ReclaimOnce = (%d, %v), want (2, dbErr)", reclaimed, err)
	}
	if len(q.calls) != 2 || q.calls[0] != "0-0" || q.calls[1] != "100-0" {
		t.Fatalf("cursors = %v, want [\"0-0\", \"100-0\"]", q.calls)
	}
	if len(q.acked) != 1 || q.acked[0] != "102-0" {
		t.Fatalf("acked = %v, want only poison job 102-0", q.acked)
	}

	// 3. Repeated cursor guard stops infinite loop.
	qLoop := &scriptedReclaimQueue{
		pages: []struct {
			jobs []platformredis.DispatchJob
			next string
			err  error
		}{
			{jobs: nil, next: "50-0"},
			{jobs: nil, next: "50-0"},
		},
	}
	if _, err := NewWorker(qLoop, failingSnapshotStore{}, &stubOfferCreator{}).ReclaimOnce(ctx); err != nil {
		t.Fatalf("repeated cursor ReclaimOnce err: %v", err)
	}
	if len(qLoop.calls) != 2 {
		t.Fatalf("repeated cursor calls = %v, want 2", qLoop.calls)
	}

	// 4. ErrNoGroup triggers EnsureGroup recreation.
	qNoGrp := &scriptedReclaimQueue{
		pages: []struct {
			jobs []platformredis.DispatchJob
			next string
			err  error
		}{
			{err: platformredis.ErrNoGroup},
		},
	}
	if _, err := NewWorker(qNoGrp, failingSnapshotStore{}, &stubOfferCreator{}).ReclaimOnce(ctx); err != nil {
		t.Fatalf("ErrNoGroup ReclaimOnce err: %v", err)
	}
	if qNoGrp.ensuredCount != 1 {
		t.Fatalf("ensuredCount = %d, want 1", qNoGrp.ensuredCount)
	}

	// 5. RunReclaimer runs on interval and exits cleanly on cancel.
	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	qRun := &scriptedReclaimQueue{}
	rw := NewWorker(qRun, failingSnapshotStore{}, &stubOfferCreator{}).WithReclaimInterval(25 * time.Millisecond)
	go func() {
		rw.RunReclaimer(runCtx)
		close(done)
	}()
	waitForCondition(t, 2*time.Second, "RunReclaimer invokes ReclaimJobs", func() bool {
		qRun.mu.Lock()
		defer qRun.mu.Unlock()
		return len(qRun.calls) >= 1
	})
	cancel()
	<-done
}
