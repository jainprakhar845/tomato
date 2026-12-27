package dispatch

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	goredis "github.com/redis/go-redis/v9"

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
