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

// R15: once an offer's TTL has passed, the expiry sweep marks it EXPIRED with
// ended_at set and re-enqueues the order, a late accept returns ErrOfferExpired,
// and the dispatch worker offers the next rider.
func TestOffer_ExpiryThenLateAccept(t *testing.T) {
	env := newOfferTestEnv(t)
	rdb := testutil.Redis(t)
	ctx := context.Background()
	stream, group := isolatedStreamGroup(t)
	t.Cleanup(func() { _ = rdb.Del(context.Background(), stream).Err() })

	city := env.seedCity(t, "R15City")
	rider1 := env.seedRider(t, city.cityID, 2, true) // 0.1 km
	rider2 := env.seedRider(t, city.cityID, 2, true) // 1.1 km
	seedGeoPing(t, rdb, city.cityID, rider1, 12.971, 77.59)
	seedGeoPing(t, rdb, city.cityID, rider2, 12.980, 77.59)
	orderID := env.seedOrder(t, city, "r15-order", types.StatusReady)

	offerSvc := NewOfferService(NewOfferStore(env.pool)).WithOfferTTL(200 * time.Millisecond)
	offer1, err := offerSvc.CreateOffer(ctx, orderID, city.cityID, rider1)
	if err != nil {
		t.Fatalf("CreateOffer rider1: %v", err)
	}

	// Wait until Postgres clock considers offer1 expired.
	waitForCondition(t, 3*time.Second, "offer1 TTL expiry in Postgres", func() bool {
		var expired bool
		_ = env.pool.QueryRow(ctx, `SELECT expires_at <= now() FROM offers WHERE id = $1`, offer1.ID).Scan(&expired)
		return expired
	})

	var seenExpiredOnEnqueue atomic.Bool
	enq := &fakeEnqueuer{
		onCalled: func(enqOrderID, enqCityID string) {
			var status string
			var endedAt *time.Time
			if err := env.pool.QueryRow(context.Background(), `
SELECT status, ended_at FROM offers WHERE id = $1`, offer1.ID).Scan(&status, &endedAt); err == nil {
				if enqOrderID == orderID && enqCityID == city.cityID && status == string(types.OfferExpired) && endedAt != nil {
					seenExpiredOnEnqueue.Store(true)
				}
			}
		},
	}
	sweeper := NewOfferExpirySweeper(env.pool, enq)
	expired, err := sweeper.SweepOnce(ctx)
	if err != nil {
		t.Fatalf("SweepOnce: %v", err)
	}
	if expired != 1 {
		t.Fatalf("expired = %d, want 1", expired)
	}
	if !seenExpiredOnEnqueue.Load() {
		t.Fatal("enqueuer did not observe committed EXPIRED offer with ended_at set")
	}
	jobs := enq.snapshot()
	if len(jobs) != 1 || jobs[0].orderID != orderID || jobs[0].cityID != city.cityID {
		t.Fatalf("reenqueued jobs = %#v, want 1 job for (%s, %s)", jobs, orderID, city.cityID)
	}

	// Late accept by rider1 gets ErrOfferExpired.
	if _, err := offerSvc.AcceptOffer(ctx, rider1, city.cityID, offer1.ID); !errors.Is(err, ErrOfferExpired) {
		t.Fatalf("late AcceptOffer err = %v, want ErrOfferExpired", err)
	}

	// Re-dispatching offers rider2 (rider1 is in cooldown).
	worker := NewWorker(platformredis.NewDispatchConsumer(rdb), NewWorkerStore(env.pool), offerSvc).
		WithStream(stream).
		WithGroup(group).
		WithCooldown(90 * time.Second)
	if err := worker.EnsureGroup(ctx); err != nil {
		t.Fatalf("EnsureGroup: %v", err)
	}
	xaddJob(t, rdb, stream, jobs[0].orderID, jobs[0].cityID)
	readJobs, err := platformredis.NewDispatchConsumer(rdb).ReadJobs(ctx, stream, group, "c-0", 1, 50*time.Millisecond)
	if err != nil || len(readJobs) != 1 {
		t.Fatalf("ReadJobs = (%#v, %v), want 1 job", readJobs, err)
	}
	if err := worker.ProcessJob(ctx, readJobs[0]); err != nil {
		t.Fatalf("ProcessJob: %v", err)
	}

	var offeredRider string
	if err := env.pool.QueryRow(ctx, `
SELECT rider_id FROM offers WHERE order_id = $1 AND status = 'OFFERED'`, orderID).Scan(&offeredRider); err != nil {
		t.Fatalf("query active offer after re-dispatch: %v", err)
	}
	if offeredRider != rider2 {
		t.Fatalf("re-dispatched offer rider = %s, want rider2=%s", offeredRider, rider2)
	}
}

func TestOfferExpirySweeper_LeavesNonExpiredAndTerminalUntouched(t *testing.T) {
	env := newOfferTestEnv(t)
	ctx := context.Background()
	city := env.seedCity(t, "ExpiryUntouchedCity")
	rider := env.seedRider(t, city.cityID, 2, true)

	orderUnexp := env.seedOrder(t, city, "eu-unexp", types.StatusReady)
	orderAcc := env.seedOrder(t, city, "eu-acc", types.StatusReady)
	orderRev := env.seedOrder(t, city, "eu-rev", types.StatusReady)
	orderExp := env.seedOrder(t, city, "eu-exp", types.StatusReady)

	reason := types.RevokeOrderCancelled
	_ = env.insertOfferDirect(t, orderUnexp, rider, types.OfferOffered, 30*time.Second, nil)
	_ = env.insertOfferDirect(t, orderAcc, rider, types.OfferAccepted, -5*time.Second, nil)
	_ = env.insertOfferDirect(t, orderRev, rider, types.OfferRevoked, -5*time.Second, &reason)
	alreadyExpired := env.insertOfferDirect(t, orderExp, rider, types.OfferExpired, -5*time.Second, nil)

	var prevEndedAt time.Time
	if err := env.pool.QueryRow(ctx, `SELECT ended_at FROM offers WHERE id = $1`, alreadyExpired).Scan(&prevEndedAt); err != nil {
		t.Fatalf("read prior ended_at: %v", err)
	}

	enq := &fakeEnqueuer{}
	expired, err := NewOfferExpirySweeper(env.pool, enq).SweepOnce(ctx)
	if err != nil {
		t.Fatalf("SweepOnce: %v", err)
	}
	if expired != 0 {
		t.Fatalf("expired = %d, want 0", expired)
	}
	if got := enq.snapshot(); len(got) != 0 {
		t.Fatalf("unexpected re-enqueues: %#v", got)
	}

	var gotEndedAt time.Time
	if err := env.pool.QueryRow(ctx, `SELECT ended_at FROM offers WHERE id = $1`, alreadyExpired).Scan(&gotEndedAt); err != nil {
		t.Fatalf("re-read ended_at: %v", err)
	}
	if !gotEndedAt.Equal(prevEndedAt) {
		t.Fatalf("already-expired ended_at changed from %v to %v", prevEndedAt, gotEndedAt)
	}
}

func TestOfferExpirySweeper_SkipsReenqueueWhenIneligible(t *testing.T) {
	env := newOfferTestEnv(t)
	ctx := context.Background()
	city := env.seedCity(t, "ExpiryNoReenqCity")
	rider1 := env.seedRider(t, city.cityID, 2, true)
	rider2 := env.seedRider(t, city.cityID, 2, true)

	// 1. Expired offer on a CANCELLED order.
	orderCancelled := env.seedOrder(t, city, "enr-cancelled", types.StatusCancelled)
	offCancelled := env.insertOfferDirect(t, orderCancelled, rider1, types.OfferOffered, -5*time.Second, nil)

	// 2. Expired offer on a READY order that already has an active assignment.
	orderAssigned := env.seedOrder(t, city, "enr-assigned", types.StatusReady)
	if _, err := env.pool.Exec(ctx, `
UPDATE dispatch_state
SET attempt = 3, next_attempt_at = now() + interval '30 seconds'
WHERE order_id = $1`, orderAssigned); err != nil {
		t.Fatalf("seed future dispatch_state for assigned order: %v", err)
	}
	var assignID string
	if err := env.pool.QueryRow(ctx, `
INSERT INTO assignments (order_id, rider_id, fencing_token, status, lease_expires_at)
VALUES ($1, $2, 1, 'ACTIVE', now() + interval '15 minutes')
RETURNING id`, orderAssigned, rider2).Scan(&assignID); err != nil {
		t.Fatalf("insert active assignment: %v", err)
	}
	if _, err := env.pool.Exec(ctx, `UPDATE orders SET active_assignment_id = $1 WHERE id = $2`, assignID, orderAssigned); err != nil {
		t.Fatalf("attach active assignment: %v", err)
	}
	offAssigned := env.insertOfferDirect(t, orderAssigned, rider1, types.OfferOffered, -5*time.Second, nil)

	enq := &fakeEnqueuer{}
	expired, err := NewOfferExpirySweeper(env.pool, enq).SweepOnce(ctx)
	if err != nil {
		t.Fatalf("SweepOnce: %v", err)
	}
	if expired != 2 {
		t.Fatalf("expired = %d, want 2", expired)
	}
	if got := enq.snapshot(); len(got) != 0 {
		t.Fatalf("unexpected re-enqueues for ineligible orders: %#v", got)
	}

	// Ineligible orders must not have dispatch_state created or reset.
	var cancelledDS int
	if err := env.pool.QueryRow(ctx, `SELECT count(*) FROM dispatch_state WHERE order_id = $1`, orderCancelled).Scan(&cancelledDS); err != nil {
		t.Fatalf("count cancelled dispatch_state: %v", err)
	}
	if cancelledDS != 0 {
		t.Fatalf("cancelled order dispatch_state rows = %d, want 0", cancelledDS)
	}
	var assignedAttempt int
	var assignedDueNow bool
	if err := env.pool.QueryRow(ctx, `
SELECT attempt, next_attempt_at <= now()
FROM dispatch_state
WHERE order_id = $1`, orderAssigned).Scan(&assignedAttempt, &assignedDueNow); err != nil {
		t.Fatalf("read assigned dispatch_state: %v", err)
	}
	if assignedAttempt != 3 || assignedDueNow {
		t.Fatalf("assigned order dispatch_state = (attempt:%d, dueNow:%v), want (3, false)", assignedAttempt, assignedDueNow)
	}

	for _, id := range []string{offCancelled, offAssigned} {
		var status string
		var endedAt *time.Time
		if err := env.pool.QueryRow(ctx, `SELECT status, ended_at FROM offers WHERE id = $1`, id).Scan(&status, &endedAt); err != nil {
			t.Fatalf("read offer %s: %v", id, err)
		}
		if status != string(types.OfferExpired) || endedAt == nil {
			t.Fatalf("offer %s = (%s, %v), want (EXPIRED, non-nil)", id, status, endedAt)
		}
	}

	// 3. Stub check: if store returns Expired=true with Reenqueue=false (e.g.
	// another active offer exists on the order), sweeper must not re-enqueue.
	stubEnq := &fakeEnqueuer{}
	stub := &stubOfferExpiryStore{
		pages: [][]ExpiredOfferCandidate{{{OfferID: "o1", OrderID: "ord1", ExpiresAt: time.Now().UTC()}}},
		outcomes: map[string]ExpireOfferOutcome{
			"o1": {Expired: true, OrderID: "ord1", CityID: "c1", Reenqueue: false},
		},
	}
	n, err := newOfferExpirySweeperWithDeps(stub, stubEnq).SweepOnce(ctx)
	if err != nil || n != 1 {
		t.Fatalf("stub SweepOnce = (%d, %v), want (1, nil)", n, err)
	}
	if got := stubEnq.snapshot(); len(got) != 0 {
		t.Fatalf("stub unexpected re-enqueues: %#v", got)
	}
}

type perOrderFailingEnqueuer struct {
	mu   sync.Mutex
	fail map[string]error
	jobs []enqueuedJob
}

func (e *perOrderFailingEnqueuer) EnqueueReady(_ context.Context, orderID, cityID string) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if err := e.fail[orderID]; err != nil {
		return err
	}
	e.jobs = append(e.jobs, enqueuedJob{orderID: orderID, cityID: cityID})
	return nil
}

func TestOfferExpirySweeper_EnqueueFailureCommitsAndContinues(t *testing.T) {
	env := newOfferTestEnv(t)
	ctx := context.Background()
	city := env.seedCity(t, "ExpiryEnqFailCity")
	rider := env.seedRider(t, city.cityID, 2, true)

	order1 := env.seedOrder(t, city, "eef-1", types.StatusReady)
	order2 := env.seedOrder(t, city, "eef-2", types.StatusReady)
	// Simulate stale future backoff on order1 and a missing dispatch_state row
	// on order2 (e.g. direct-SQL READY order).
	if _, err := env.pool.Exec(ctx, `
UPDATE dispatch_state
SET attempt = 4, last_enqueued_at = now(), next_attempt_at = now() + interval '30 seconds'
WHERE order_id = $1`, order1); err != nil {
		t.Fatalf("set stale dispatch_state on order1: %v", err)
	}
	if _, err := env.pool.Exec(ctx, `DELETE FROM dispatch_state WHERE order_id = $1`, order2); err != nil {
		t.Fatalf("delete dispatch_state on order2: %v", err)
	}
	off1 := env.insertOfferDirect(t, order1, rider, types.OfferOffered, -10*time.Second, nil)
	off2 := env.insertOfferDirect(t, order2, rider, types.OfferOffered, -5*time.Second, nil)

	wantErr := errors.New("redis down")
	enq := &perOrderFailingEnqueuer{fail: map[string]error{order1: wantErr}}

	expired, err := NewOfferExpirySweeper(env.pool, enq).SweepOnce(ctx)
	if !errors.Is(err, wantErr) {
		t.Fatalf("SweepOnce err = %v, want %v", err, wantErr)
	}
	if expired != 2 {
		t.Fatalf("expired = %d, want 2", expired)
	}
	for _, id := range []string{off1, off2} {
		var status string
		if err := env.pool.QueryRow(ctx, `SELECT status FROM offers WHERE id = $1`, id).Scan(&status); err != nil {
			t.Fatalf("read offer %s: %v", id, err)
		}
		if status != string(types.OfferExpired) {
			t.Fatalf("offer %s status = %s, want EXPIRED", id, status)
		}
	}
	for _, oid := range []string{order1, order2} {
		var (
			attempt        int
			lastEnqueuedAt *time.Time
			dueNow         bool
		)
		if err := env.pool.QueryRow(ctx, `
SELECT attempt, last_enqueued_at, next_attempt_at <= now()
FROM dispatch_state
WHERE order_id = $1`, oid).Scan(&attempt, &lastEnqueuedAt, &dueNow); err != nil {
			t.Fatalf("read dispatch_state for order %s: %v", oid, err)
		}
		if attempt != 0 || lastEnqueuedAt != nil || !dueNow {
			t.Fatalf("order %s dispatch_state = (attempt:%d, last_enqueued_at:%v, dueNow:%v), want (0, nil, true)",
				oid, attempt, lastEnqueuedAt, dueNow)
		}
	}
	if len(enq.jobs) != 1 || enq.jobs[0].orderID != order2 {
		t.Fatalf("enqueued jobs = %#v, want only order2=%s", enq.jobs, order2)
	}
}

type stubOfferExpiryStore struct {
	pages    [][]ExpiredOfferCandidate
	cursors  []string
	outcomes map[string]ExpireOfferOutcome
	errs     map[string]error
	pageIdx  int
}

func (s *stubOfferExpiryStore) ListExpiredOffersBatch(_ context.Context, afterExpiresAt *time.Time, afterID string, _ int) ([]ExpiredOfferCandidate, error) {
	if afterExpiresAt == nil {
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

func (s *stubOfferExpiryStore) ExpireOffer(_ context.Context, offerID, _ string) (ExpireOfferOutcome, error) {
	if err := s.errs[offerID]; err != nil {
		return ExpireOfferOutcome{}, err
	}
	return s.outcomes[offerID], nil
}

func TestOfferExpirySweeper_KeysetAdvancesPastFailingRow(t *testing.T) {
	t0 := time.Now().UTC().Add(-10 * time.Second).Truncate(time.Microsecond)
	rowErr := errors.New("lock timeout")
	stub := &stubOfferExpiryStore{
		pages: [][]ExpiredOfferCandidate{
			{
				{OfferID: "offer-1", OrderID: "order-1", ExpiresAt: t0},
				{OfferID: "offer-2", OrderID: "order-2", ExpiresAt: t0.Add(time.Second)},
			},
			{
				{OfferID: "offer-3", OrderID: "order-3", ExpiresAt: t0.Add(2 * time.Second)},
			},
		},
		errs: map[string]error{"offer-1": rowErr},
		outcomes: map[string]ExpireOfferOutcome{
			"offer-2": {Expired: true, OrderID: "order-2", CityID: "city-1", Reenqueue: true},
			"offer-3": {Expired: true, OrderID: "order-3", CityID: "city-1", Reenqueue: true},
		},
	}
	enq := &fakeEnqueuer{}
	expired, err := newOfferExpirySweeperWithDeps(stub, enq).WithBatchSize(2).SweepOnce(context.Background())
	if !errors.Is(err, rowErr) {
		t.Fatalf("SweepOnce err = %v, want %v", err, rowErr)
	}
	if expired != 2 {
		t.Fatalf("expired = %d, want 2", expired)
	}
	if len(stub.cursors) != 2 || stub.cursors[0] != "" || stub.cursors[1] != "offer-2" {
		t.Fatalf("pagination cursors = %v, want [\"\", \"offer-2\"]", stub.cursors)
	}
	jobs := enq.snapshot()
	if len(jobs) != 2 || jobs[0].orderID != "order-2" || jobs[1].orderID != "order-3" {
		t.Fatalf("reenqueued jobs = %#v, want order-2 and order-3", jobs)
	}
}

func TestOfferExpirySweeper_ConcurrentSweepersExpireOnce(t *testing.T) {
	env := newOfferTestEnv(t)
	ctx := context.Background()
	city := env.seedCity(t, "ExpiryConcurrentCity")
	rider := env.seedRider(t, city.cityID, 2, true)
	orderID := env.seedOrder(t, city, "ec-1", types.StatusReady)
	_ = env.insertOfferDirect(t, orderID, rider, types.OfferOffered, -5*time.Second, nil)

	enq := &fakeEnqueuer{}
	const workers = 4
	start := make(chan struct{})
	var (
		wg           sync.WaitGroup
		totalExpired atomic.Int64
		errs         = make(chan error, workers)
	)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			sw := NewOfferExpirySweeper(env.pool, enq)
			<-start
			n, err := sw.SweepOnce(ctx)
			totalExpired.Add(int64(n))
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
	if totalExpired.Load() != 1 {
		t.Fatalf("totalExpired = %d, want 1", totalExpired.Load())
	}
	if jobs := enq.snapshot(); len(jobs) != 1 || jobs[0].orderID != orderID {
		t.Fatalf("reenqueued jobs = %#v, want exactly 1 for order %s", jobs, orderID)
	}
}

func TestOfferExpirySweeper_NilDepsAndRunLoop(t *testing.T) {
	ctx := context.Background()
	var nilSweeper *OfferExpirySweeper
	if _, err := nilSweeper.SweepOnce(ctx); err == nil {
		t.Fatal("nil sweeper SweepOnce err = nil, want error")
	}
	if _, err := NewOfferExpirySweeper(nil, nil).SweepOnce(ctx); err == nil {
		t.Fatal("nil deps SweepOnce err = nil, want error")
	}
	var nilStore *OfferExpiryStore
	if _, err := nilStore.ListExpiredOffersBatch(ctx, nil, "", 10); err == nil {
		t.Fatal("nil store ListExpiredOffersBatch err = nil, want error")
	}
	if _, err := nilStore.ExpireOffer(ctx, "o1", "ord1"); err == nil {
		t.Fatal("nil store ExpireOffer err = nil, want error")
	}

	env := newOfferTestEnv(t)
	city := env.seedCity(t, "ExpiryRunCity")
	rider := env.seedRider(t, city.cityID, 2, true)
	orderID := env.seedOrder(t, city, "er-1", types.StatusReady)
	offerID := env.insertOfferDirect(t, orderID, rider, types.OfferOffered, -2*time.Second, nil)

	// Nil enqueuer commits EXPIRED without panicking; Run stops cleanly on cancel.
	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	sw := NewOfferExpirySweeper(env.pool, nil).WithInterval(30 * time.Millisecond)
	go func() {
		sw.Run(runCtx)
		close(done)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})

	waitForCondition(t, 3*time.Second, "offer expired by Run loop", func() bool {
		var status string
		_ = env.pool.QueryRow(ctx, `SELECT status FROM offers WHERE id = $1`, offerID).Scan(&status)
		return status == string(types.OfferExpired)
	})
}
