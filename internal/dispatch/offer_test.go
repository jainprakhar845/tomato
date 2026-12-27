package dispatch

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	migrations "github.com/jainprakhar845/tomato/db/migrations"
	"github.com/jainprakhar845/tomato/internal/platform/postgres"
	"github.com/jainprakhar845/tomato/internal/testutil"
	"github.com/jainprakhar845/tomato/internal/types"
)

var offerSchemaSeq atomic.Uint64

type offerTestEnv struct {
	pool *pgxpool.Pool
}

type offerSeedCity struct {
	cityID       string
	customerID   string
	restaurantID string
}

func newOfferTestEnv(t *testing.T) offerTestEnv {
	t.Helper()
	base := testutil.DB(t)
	schema := fmt.Sprintf("dispatch_offer_test_%d_%d", os.Getpid(), offerSchemaSeq.Add(1))
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if _, err := base.Exec(ctx, "CREATE SCHEMA "+pgx.Identifier{schema}.Sanitize()); err != nil {
		t.Fatalf("create schema %s: %v", schema, err)
	}
	t.Cleanup(func() {
		dropCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if _, err := base.Exec(dropCtx, "DROP SCHEMA "+pgx.Identifier{schema}.Sanitize()+" CASCADE"); err != nil {
			t.Logf("drop schema %s: %v", schema, err)
		}
	})

	cfg := base.Config().Copy()
	cfg.ConnConfig.RuntimeParams["search_path"] = schema
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatalf("open scoped pool: %v", err)
	}
	t.Cleanup(pool.Close)
	if err := postgres.Migrate(ctx, pool, migrations.FS); err != nil {
		t.Fatalf("migrate schema %s: %v", schema, err)
	}
	return offerTestEnv{pool: pool}
}

func (e offerTestEnv) seedCity(t *testing.T, name string) offerSeedCity {
	t.Helper()
	ctx := context.Background()
	var c offerSeedCity
	if err := e.pool.QueryRow(ctx, `INSERT INTO cities (name) VALUES ($1) RETURNING id`, name).Scan(&c.cityID); err != nil {
		t.Fatalf("seed city: %v", err)
	}
	if err := e.pool.QueryRow(ctx, `INSERT INTO customers (city_id, name) VALUES ($1, 'cust') RETURNING id`, c.cityID).Scan(&c.customerID); err != nil {
		t.Fatalf("seed customer: %v", err)
	}
	if err := e.pool.QueryRow(ctx, `INSERT INTO restaurants (city_id, name, lat, lng) VALUES ($1, 'rest', 12.97, 77.59) RETURNING id`, c.cityID).Scan(&c.restaurantID); err != nil {
		t.Fatalf("seed restaurant: %v", err)
	}
	return c
}

func (e offerTestEnv) seedRider(t *testing.T, cityID string, capacity int, isOnline bool) string {
	t.Helper()
	var id string
	if err := e.pool.QueryRow(context.Background(), `
INSERT INTO riders (city_id, capacity, is_online)
VALUES ($1, $2, $3)
RETURNING id`, cityID, capacity, isOnline).Scan(&id); err != nil {
		t.Fatalf("seed rider: %v", err)
	}
	return id
}

func (e offerTestEnv) seedOrder(t *testing.T, c offerSeedCity, idemKey string, status types.OrderStatus) string {
	t.Helper()
	ctx := context.Background()
	var id string
	if err := e.pool.QueryRow(ctx, `
INSERT INTO orders (
  city_id, restaurant_id, customer_id, idempotency_key, request_hash,
  status, total, delivery_lat, delivery_lng, payment_due_at
) VALUES ($1, $2, $3, $4, 'hash', $5, 100.00, 12.98, 77.60, now() + interval '15 minutes')
RETURNING id`, c.cityID, c.restaurantID, c.customerID, idemKey, string(status)).Scan(&id); err != nil {
		t.Fatalf("seed order: %v", err)
	}
	if status == types.StatusReady {
		if _, err := e.pool.Exec(ctx, `
INSERT INTO dispatch_state (order_id, attempt, next_attempt_at)
VALUES ($1, 0, now())`, id); err != nil {
			t.Fatalf("seed dispatch_state: %v", err)
		}
	}
	return id
}

func (e offerTestEnv) insertOfferDirect(t *testing.T, orderID, riderID string, status types.OfferStatus, ttl time.Duration, revokeReason *types.RevokeReason) string {
	t.Helper()
	var reason any
	if revokeReason != nil {
		reason = string(*revokeReason)
	}
	var ended any
	if status != types.OfferOffered {
		ended = time.Now().UTC()
	}
	var id string
	if err := e.pool.QueryRow(context.Background(), `
INSERT INTO offers (order_id, rider_id, status, revoke_reason, expires_at, ended_at)
VALUES ($1, $2, $3, $4, now() + make_interval(secs => $5), $6)
RETURNING id`, orderID, riderID, string(status), reason, ttl.Seconds(), ended).Scan(&id); err != nil {
		t.Fatalf("insert offer direct: %v", err)
	}
	return id
}

type enqueuedJob struct {
	orderID string
	cityID  string
}

type fakeEnqueuer struct {
	mu       sync.Mutex
	jobs     []enqueuedJob
	err      error
	onCalled func(orderID, cityID string)
}

func (f *fakeEnqueuer) EnqueueReady(_ context.Context, orderID, cityID string) error {
	if f.onCalled != nil {
		f.onCalled(orderID, cityID)
	}
	f.mu.Lock()
	f.jobs = append(f.jobs, enqueuedJob{orderID: orderID, cityID: cityID})
	f.mu.Unlock()
	return f.err
}

func (f *fakeEnqueuer) snapshot() []enqueuedJob {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]enqueuedJob, len(f.jobs))
	copy(out, f.jobs)
	return out
}

// R10: the same offer is accepted concurrently by two callers. One succeeds
// with one assignment; the other gets ErrOfferConflict.
func TestAccept_TwoRidersSameOffer(t *testing.T) {
	env := newOfferTestEnv(t)
	ctx := context.Background()
	city := env.seedCity(t, "R10City")
	svc := NewOfferService(NewOfferStore(env.pool))

	t.Run("two distinct riders", func(t *testing.T) {
		riderA := env.seedRider(t, city.cityID, 2, true)
		riderB := env.seedRider(t, city.cityID, 2, true)
		orderID := env.seedOrder(t, city, "r10-distinct", types.StatusReady)
		offer, err := svc.CreateOffer(ctx, orderID, city.cityID, riderA)
		if err != nil {
			t.Fatalf("CreateOffer: %v", err)
		}

		start := make(chan struct{})
		errs := make([]error, 2)
		var wg sync.WaitGroup
		callers := []string{riderA, riderB}
		for i, rid := range callers {
			wg.Add(1)
			go func(idx int, riderID string) {
				defer wg.Done()
				<-start
				_, errs[idx] = svc.AcceptOffer(ctx, riderID, city.cityID, offer.ID)
			}(i, rid)
		}
		close(start)
		wg.Wait()

		if errs[0] != nil {
			t.Fatalf("assigned rider accept err = %v, want nil", errs[0])
		}
		if !errors.Is(errs[1], ErrOfferConflict) {
			t.Fatalf("other rider accept err = %v, want ErrOfferConflict", errs[1])
		}

		var assignments int
		if err := env.pool.QueryRow(ctx, `SELECT count(*) FROM assignments WHERE order_id = $1 AND status = 'ACTIVE'`, orderID).Scan(&assignments); err != nil {
			t.Fatalf("count assignments: %v", err)
		}
		if assignments != 1 {
			t.Fatalf("active assignments = %d, want 1", assignments)
		}
	})

	t.Run("same rider concurrent double accept", func(t *testing.T) {
		rider := env.seedRider(t, city.cityID, 2, true)
		orderID := env.seedOrder(t, city, "r10-same", types.StatusReady)
		offer, err := svc.CreateOffer(ctx, orderID, city.cityID, rider)
		if err != nil {
			t.Fatalf("CreateOffer: %v", err)
		}

		const callers = 6
		start := make(chan struct{})
		errs := make([]error, callers)
		var wg sync.WaitGroup
		for i := 0; i < callers; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				<-start
				_, errs[idx] = svc.AcceptOffer(ctx, rider, city.cityID, offer.ID)
			}(i)
		}
		close(start)
		wg.Wait()

		succeeded := 0
		conflicts := 0
		for _, err := range errs {
			switch {
			case err == nil:
				succeeded++
			case errors.Is(err, ErrOfferConflict):
				conflicts++
			default:
				t.Fatalf("unexpected error: %v", err)
			}
		}
		if succeeded != 1 || conflicts != callers-1 {
			t.Fatalf("got succeeded=%d conflicts=%d, want 1 and %d", succeeded, conflicts, callers-1)
		}

		var (
			assignments  int
			accepted     int
			fencingToken int64
			activeAID    *string
		)
		if err := env.pool.QueryRow(ctx, `SELECT count(*) FROM assignments WHERE order_id = $1`, orderID).Scan(&assignments); err != nil {
			t.Fatalf("count assignments: %v", err)
		}
		if err := env.pool.QueryRow(ctx, `SELECT count(*) FROM offers WHERE id = $1 AND status = 'ACCEPTED'`, offer.ID).Scan(&accepted); err != nil {
			t.Fatalf("count accepted offers: %v", err)
		}
		if err := env.pool.QueryRow(ctx, `SELECT fencing_token, active_assignment_id FROM orders WHERE id = $1`, orderID).Scan(&fencingToken, &activeAID); err != nil {
			t.Fatalf("read order: %v", err)
		}
		if assignments != 1 || accepted != 1 || fencingToken != 1 || activeAID == nil {
			t.Fatalf("state=(assignments:%d, accepted:%d, token:%d, activeAID:%v), want (1, 1, 1, non-nil)", assignments, accepted, fencingToken, activeAID)
		}
	})
}

// R11: one rider with capacity 1, two orders, two workers offering
// concurrently -> exactly one OFFERED offer for that rider.
func TestOffer_CapacityBoundedAtCreation(t *testing.T) {
	env := newOfferTestEnv(t)
	ctx := context.Background()
	city := env.seedCity(t, "R11City")
	riderID := env.seedRider(t, city.cityID, 1, true)
	order1 := env.seedOrder(t, city, "r11-order-1", types.StatusReady)
	order2 := env.seedOrder(t, city, "r11-order-2", types.StatusReady)
	svc := NewOfferService(NewOfferStore(env.pool))

	start := make(chan struct{})
	errs := make([]error, 2)
	var wg sync.WaitGroup
	for i, oid := range []string{order1, order2} {
		wg.Add(1)
		go func(idx int, orderID string) {
			defer wg.Done()
			<-start
			_, errs[idx] = svc.CreateOffer(ctx, orderID, city.cityID, riderID)
		}(i, oid)
	}
	close(start)
	wg.Wait()

	created := 0
	atCap := 0
	for _, err := range errs {
		switch {
		case err == nil:
			created++
		case errors.Is(err, ErrRiderAtCapacity):
			atCap++
		default:
			t.Fatalf("unexpected error: %v", err)
		}
	}
	if created != 1 || atCap != 1 {
		t.Fatalf("got created=%d atCap=%d, want 1 and 1 (errs=%v)", created, atCap, errs)
	}

	var offeredCount int
	if err := env.pool.QueryRow(ctx, `SELECT count(*) FROM offers WHERE rider_id = $1 AND status = 'OFFERED'`, riderID).Scan(&offeredCount); err != nil {
		t.Fatalf("count offers: %v", err)
	}
	if offeredCount != 1 {
		t.Fatalf("OFFERED rows for rider = %d, want 1", offeredCount)
	}
}

// R12: two offers are inserted directly for a rider with capacity 1, then
// accepted concurrently -> one ACTIVE assignment; the other accept returns
// ErrCapacityExceeded, its offer is committed as REVOKED (reason CAPACITY),
// and the order is re-enqueued after commit.
func TestAccept_CapacityAnomaly(t *testing.T) {
	env := newOfferTestEnv(t)
	ctx := context.Background()
	city := env.seedCity(t, "R12City")
	riderID := env.seedRider(t, city.cityID, 1, true)
	order1 := env.seedOrder(t, city, "r12-order-1", types.StatusReady)
	order2 := env.seedOrder(t, city, "r12-order-2", types.StatusReady)
	offer1 := env.insertOfferDirect(t, order1, riderID, types.OfferOffered, 30*time.Second, nil)
	offer2 := env.insertOfferDirect(t, order2, riderID, types.OfferOffered, 30*time.Second, nil)

	var seenRevokedInEnqueue atomic.Bool
	enq := &fakeEnqueuer{
		onCalled: func(orderID, _ string) {
			var status string
			var reason *string
			var ended *time.Time
			if err := env.pool.QueryRow(context.Background(), `
SELECT status, revoke_reason, ended_at
FROM offers
WHERE order_id = $1 AND rider_id = $2`, orderID, riderID).Scan(&status, &reason, &ended); err == nil {
				if status == string(types.OfferRevoked) && reason != nil && *reason == string(types.RevokeCapacity) && ended != nil {
					seenRevokedInEnqueue.Store(true)
				}
			}
		},
	}
	svc := NewOfferService(NewOfferStore(env.pool)).WithEnqueuer(enq)

	start := make(chan struct{})
	errs := make([]error, 2)
	var wg sync.WaitGroup
	for i, offerID := range []string{offer1, offer2} {
		wg.Add(1)
		go func(idx int, oid string) {
			defer wg.Done()
			<-start
			_, errs[idx] = svc.AcceptOffer(ctx, riderID, city.cityID, oid)
		}(i, offerID)
	}
	close(start)
	wg.Wait()

	accepted := 0
	capExceeded := 0
	for _, err := range errs {
		switch {
		case err == nil:
			accepted++
		case errors.Is(err, ErrCapacityExceeded):
			capExceeded++
		default:
			t.Fatalf("unexpected error: %v", err)
		}
	}
	if accepted != 1 || capExceeded != 1 {
		t.Fatalf("got accepted=%d capExceeded=%d, want 1 and 1 (errs=%v)", accepted, capExceeded, errs)
	}

	var activeAssignments int
	if err := env.pool.QueryRow(ctx, `SELECT count(*) FROM assignments WHERE rider_id = $1 AND status = 'ACTIVE'`, riderID).Scan(&activeAssignments); err != nil {
		t.Fatalf("count active assignments: %v", err)
	}
	if activeAssignments != 1 {
		t.Fatalf("ACTIVE assignments for rider = %d, want 1", activeAssignments)
	}

	var revokedCount int
	if err := env.pool.QueryRow(ctx, `
SELECT count(*) FROM offers
WHERE rider_id = $1 AND status = 'REVOKED' AND revoke_reason = 'CAPACITY' AND ended_at IS NOT NULL`, riderID).Scan(&revokedCount); err != nil {
		t.Fatalf("count revoked offers: %v", err)
	}
	if revokedCount != 1 {
		t.Fatalf("REVOKED(CAPACITY) offers = %d, want 1", revokedCount)
	}

	jobs := enq.snapshot()
	if len(jobs) != 1 || jobs[0].cityID != city.cityID {
		t.Fatalf("reenqueued jobs = %#v, want 1 job for city %s", jobs, city.cityID)
	}
	if !seenRevokedInEnqueue.Load() {
		t.Fatalf("enqueuer did not observe committed REVOKED(CAPACITY) offer; enqueue must happen after commit")
	}
}

// R13: a rider with capacity 2 accepts two offers; a third order cannot be
// offered to that rider, and the rider's ACTIVE count stays <= 2.
func TestAccept_CapacityTwo_ThenThird(t *testing.T) {
	env := newOfferTestEnv(t)
	ctx := context.Background()
	city := env.seedCity(t, "R13City")
	riderID := env.seedRider(t, city.cityID, 2, true)
	svc := NewOfferService(NewOfferStore(env.pool))

	order1 := env.seedOrder(t, city, "r13-1", types.StatusReady)
	order2 := env.seedOrder(t, city, "r13-2", types.StatusReady)
	order3 := env.seedOrder(t, city, "r13-3", types.StatusReady)

	offer1, err := svc.CreateOffer(ctx, order1, city.cityID, riderID)
	if err != nil {
		t.Fatalf("CreateOffer 1: %v", err)
	}
	offer2, err := svc.CreateOffer(ctx, order2, city.cityID, riderID)
	if err != nil {
		t.Fatalf("CreateOffer 2: %v", err)
	}
	if _, err := svc.AcceptOffer(ctx, riderID, city.cityID, offer1.ID); err != nil {
		t.Fatalf("AcceptOffer 1: %v", err)
	}
	if _, err := svc.AcceptOffer(ctx, riderID, city.cityID, offer2.ID); err != nil {
		t.Fatalf("AcceptOffer 2: %v", err)
	}

	if _, err := svc.CreateOffer(ctx, order3, city.cityID, riderID); !errors.Is(err, ErrRiderAtCapacity) {
		t.Fatalf("CreateOffer 3 err = %v, want ErrRiderAtCapacity", err)
	}

	var activeCount, offer3Count int
	if err := env.pool.QueryRow(ctx, `SELECT count(*) FROM assignments WHERE rider_id = $1 AND status = 'ACTIVE'`, riderID).Scan(&activeCount); err != nil {
		t.Fatalf("count active: %v", err)
	}
	if err := env.pool.QueryRow(ctx, `SELECT count(*) FROM offers WHERE order_id = $1`, order3).Scan(&offer3Count); err != nil {
		t.Fatalf("count order3 offers: %v", err)
	}
	if activeCount != 2 || offer3Count != 0 {
		t.Fatalf("got active=%d order3Offers=%d, want 2 and 0", activeCount, offer3Count)
	}
}

func TestOffer_LazyExpiryCommitsAndReenqueues(t *testing.T) {
	env := newOfferTestEnv(t)
	ctx := context.Background()
	city := env.seedCity(t, "LazyExpiryCity")
	rider1 := env.seedRider(t, city.cityID, 2, true)
	rider2 := env.seedRider(t, city.cityID, 2, true)
	orderID := env.seedOrder(t, city, "lazy-exp-1", types.StatusReady)
	offerID := env.insertOfferDirect(t, orderID, rider1, types.OfferOffered, -5*time.Second, nil)

	var seenExpiredInEnqueue atomic.Bool
	enq := &fakeEnqueuer{
		err: errors.New("redis unavailable"),
		onCalled: func(_, _ string) {
			var status string
			var reason *string
			var ended *time.Time
			if err := env.pool.QueryRow(context.Background(), `SELECT status, revoke_reason, ended_at FROM offers WHERE id = $1`, offerID).Scan(&status, &reason, &ended); err == nil {
				if status == string(types.OfferExpired) && reason == nil && ended != nil {
					seenExpiredInEnqueue.Store(true)
				}
			}
		},
	}
	svc := NewOfferService(NewOfferStore(env.pool)).WithEnqueuer(enq)

	// Even when post-commit enqueue fails, AcceptOffer still returns
	// ErrOfferExpired and the EXPIRED transition stays committed.
	if _, err := svc.AcceptOffer(ctx, rider1, city.cityID, offerID); !errors.Is(err, ErrOfferExpired) {
		t.Fatalf("AcceptOffer expired err = %v, want ErrOfferExpired", err)
	}
	if !seenExpiredInEnqueue.Load() {
		t.Fatalf("enqueuer did not observe committed EXPIRED offer")
	}
	jobs := enq.snapshot()
	if len(jobs) != 1 || jobs[0].orderID != orderID || jobs[0].cityID != city.cityID {
		t.Fatalf("reenqueued jobs = %#v, want order %s in city %s", jobs, orderID, city.cityID)
	}

	// one_active_offer_per_order is released immediately, so rider2 can be offered.
	if _, err := svc.CreateOffer(ctx, orderID, city.cityID, rider2); err != nil {
		t.Fatalf("CreateOffer for rider2 after lazy expiry: %v", err)
	}
}

func TestOffer_EnqueueFailureAfterCapacityRevokeStillReturnsCapacityExceeded(t *testing.T) {
	env := newOfferTestEnv(t)
	ctx := context.Background()
	city := env.seedCity(t, "CapEnqFailCity")
	riderID := env.seedRider(t, city.cityID, 1, true)
	order1 := env.seedOrder(t, city, "cap-fail-1", types.StatusReady)
	order2 := env.seedOrder(t, city, "cap-fail-2", types.StatusReady)
	offer1 := env.insertOfferDirect(t, order1, riderID, types.OfferOffered, 30*time.Second, nil)
	offer2 := env.insertOfferDirect(t, order2, riderID, types.OfferOffered, 30*time.Second, nil)

	enq := &fakeEnqueuer{err: errors.New("stream down")}
	svc := NewOfferService(NewOfferStore(env.pool)).WithEnqueuer(enq)

	if _, err := svc.AcceptOffer(ctx, riderID, city.cityID, offer1); err != nil {
		t.Fatalf("accept offer1: %v", err)
	}
	if _, err := svc.AcceptOffer(ctx, riderID, city.cityID, offer2); !errors.Is(err, ErrCapacityExceeded) {
		t.Fatalf("accept offer2 err = %v, want ErrCapacityExceeded", err)
	}

	var status, reason string
	if err := env.pool.QueryRow(ctx, `SELECT status, revoke_reason FROM offers WHERE id = $1`, offer2).Scan(&status, &reason); err != nil {
		t.Fatalf("read offer2: %v", err)
	}
	if status != string(types.OfferRevoked) || reason != string(types.RevokeCapacity) {
		t.Fatalf("offer2 state = (%s, %s), want (REVOKED, CAPACITY)", status, reason)
	}
}

func TestOffer_CreateOfferResetsAttemptAndConfiguresDurations(t *testing.T) {
	env := newOfferTestEnv(t)
	ctx := context.Background()
	cityA := env.seedCity(t, "CreateOfferCityA")
	cityB := env.seedCity(t, "CreateOfferCityB")
	// is_online=false is deliberately allowed inside CreateOffer (Q3).
	riderA := env.seedRider(t, cityA.cityID, 2, false)
	riderB := env.seedRider(t, cityB.cityID, 2, true)
	orderReady := env.seedOrder(t, cityA, "co-ready", types.StatusReady)
	orderAccepted := env.seedOrder(t, cityA, "co-accepted", types.StatusAccepted)
	orderReady2 := env.seedOrder(t, cityA, "co-ready-2", types.StatusReady)

	if _, err := env.pool.Exec(ctx, `UPDATE dispatch_state SET attempt = 4 WHERE order_id = $1`, orderReady); err != nil {
		t.Fatalf("set attempt: %v", err)
	}

	svc := NewOfferService(NewOfferStore(env.pool)).
		WithOfferTTL(45 * time.Second).
		WithDBLeaseFallback(600 * time.Second)

	// Job-stop errors.
	if _, err := svc.CreateOffer(ctx, "99999999-9999-4999-8999-999999999999", cityA.cityID, riderA); !errors.Is(err, ErrOrderNotFound) {
		t.Fatalf("missing order err = %v, want ErrOrderNotFound", err)
	}
	if _, err := svc.CreateOffer(ctx, orderReady, cityB.cityID, riderA); !errors.Is(err, ErrCityMismatch) {
		t.Fatalf("city mismatch err = %v, want ErrCityMismatch", err)
	}
	if _, err := svc.CreateOffer(ctx, orderAccepted, cityA.cityID, riderA); !errors.Is(err, ErrOrderNotDispatchable) {
		t.Fatalf("accepted order err = %v, want ErrOrderNotDispatchable", err)
	}

	// Candidate-skip errors.
	if _, err := svc.CreateOffer(ctx, orderReady, cityA.cityID, "88888888-8888-4888-8888-888888888888"); !errors.Is(err, ErrRiderUnavailable) {
		t.Fatalf("missing rider err = %v, want ErrRiderUnavailable", err)
	}
	if _, err := svc.CreateOffer(ctx, orderReady, cityA.cityID, riderB); !errors.Is(err, ErrRiderUnavailable) {
		t.Fatalf("cross-city rider err = %v, want ErrRiderUnavailable", err)
	}

	// Success resets dispatch_state.attempt to 0 and applies configured TTL.
	offer, err := svc.CreateOffer(ctx, orderReady, cityA.cityID, riderA)
	if err != nil {
		t.Fatalf("CreateOffer success: %v", err)
	}
	var attempt int
	if err := env.pool.QueryRow(ctx, `SELECT attempt FROM dispatch_state WHERE order_id = $1`, orderReady).Scan(&attempt); err != nil {
		t.Fatalf("read attempt: %v", err)
	}
	if attempt != 0 {
		t.Fatalf("attempt = %d, want 0", attempt)
	}
	if got := offer.ExpiresAt.Sub(offer.CreatedAt); got != 45*time.Second {
		t.Fatalf("offer TTL = %v, want 45s", got)
	}

	// Second offer for same order is a job-stop error.
	if _, err := svc.CreateOffer(ctx, orderReady, cityA.cityID, riderA); !errors.Is(err, ErrOrderHasActiveOffer) {
		t.Fatalf("duplicate offer err = %v, want ErrOrderHasActiveOffer", err)
	}

	// Accept applies configured DB lease fallback.
	if _, err := svc.AcceptOffer(ctx, riderA, cityA.cityID, offer.ID); err != nil {
		t.Fatalf("AcceptOffer: %v", err)
	}
	var leaseDeltaSeconds float64
	if err := env.pool.QueryRow(ctx, `
SELECT EXTRACT(EPOCH FROM (lease_expires_at - created_at))
FROM assignments
WHERE order_id = $1`, orderReady).Scan(&leaseDeltaSeconds); err != nil {
		t.Fatalf("read lease delta: %v", err)
	}
	if leaseDeltaSeconds != 600 {
		t.Fatalf("lease fallback seconds = %v, want 600", leaseDeltaSeconds)
	}

	// Already-assigned order is a job-stop error.
	if _, err := svc.CreateOffer(ctx, orderReady, cityA.cityID, riderA); !errors.Is(err, ErrOrderNotDispatchable) {
		t.Fatalf("assigned order err = %v, want ErrOrderNotDispatchable", err)
	}

	// ACTIVE (1) + OFFERED (1) == capacity (2) rejects a 3rd offer.
	if _, err := svc.CreateOffer(ctx, orderReady2, cityA.cityID, riderA); err != nil {
		t.Fatalf("second order offer for cap-2 rider: %v", err)
	}
	orderReady3 := env.seedOrder(t, cityA, "co-ready-3", types.StatusReady)
	if _, err := svc.CreateOffer(ctx, orderReady3, cityA.cityID, riderA); !errors.Is(err, ErrRiderAtCapacity) {
		t.Fatalf("in-flight cap-2 rider err = %v, want ErrRiderAtCapacity", err)
	}
}

func TestOffer_AcceptAndListFailuresAndValidation(t *testing.T) {
	env := newOfferTestEnv(t)
	ctx := context.Background()
	cityA := env.seedCity(t, "OfferFailCityA")
	cityB := env.seedCity(t, "OfferFailCityB")
	riderA := env.seedRider(t, cityA.cityID, 2, true)
	riderB := env.seedRider(t, cityB.cityID, 2, true)
	orderCancelled := env.seedOrder(t, cityA, "of-cancelled", types.StatusCancelled)
	orderReady := env.seedOrder(t, cityA, "of-ready", types.StatusReady)
	revokeReason := types.RevokeOrderCancelled
	revokedOffer := env.insertOfferDirect(t, orderReady, riderA, types.OfferRevoked, 30*time.Second, &revokeReason)
	expiredOffer := env.insertOfferDirect(t, orderReady, riderA, types.OfferExpired, -1*time.Second, nil)
	cancelledOrderOffer := env.insertOfferDirect(t, orderCancelled, riderA, types.OfferOffered, 30*time.Second, nil)
	activeOffer := env.insertOfferDirect(t, orderReady, riderA, types.OfferOffered, 30*time.Second, nil)
	_ = env.insertOfferDirect(t, env.seedOrder(t, cityA, "of-stale-offered", types.StatusReady), riderA, types.OfferOffered, -10*time.Second, nil)

	svc := NewOfferService(NewOfferStore(env.pool))

	// Non-UUID validation prevents Postgres 22P02.
	if _, err := svc.CreateOffer(ctx, "not-uuid", cityA.cityID, riderA); !errors.Is(err, ErrValidation) {
		t.Fatalf("CreateOffer bad order uuid err = %v, want ErrValidation", err)
	}
	if _, err := svc.ListOffers(ctx, "not-uuid", cityA.cityID); !errors.Is(err, ErrValidation) {
		t.Fatalf("ListOffers bad rider uuid err = %v, want ErrValidation", err)
	}
	if _, err := svc.AcceptOffer(ctx, riderA, "not-uuid", activeOffer); !errors.Is(err, ErrValidation) {
		t.Fatalf("AcceptOffer bad city uuid err = %v, want ErrValidation", err)
	}
	if _, err := svc.AcceptOffer(ctx, riderA, cityA.cityID, "not-uuid"); !errors.Is(err, ErrValidation) {
		t.Fatalf("AcceptOffer bad offer uuid err = %v, want ErrValidation", err)
	}

	// Wrong city claim -> ErrRiderNotFound.
	if _, err := svc.ListOffers(ctx, riderA, cityB.cityID); !errors.Is(err, ErrRiderNotFound) {
		t.Fatalf("ListOffers wrong city err = %v, want ErrRiderNotFound", err)
	}
	if _, err := svc.AcceptOffer(ctx, riderA, cityB.cityID, activeOffer); !errors.Is(err, ErrRiderNotFound) {
		t.Fatalf("AcceptOffer wrong city err = %v, want ErrRiderNotFound", err)
	}

	// ListOffers returns only unexpired OFFERED offers.
	items, err := svc.ListOffers(ctx, riderA, cityA.cityID)
	if err != nil {
		t.Fatalf("ListOffers: %v", err)
	}
	if len(items) != 2 {
		t.Fatalf("ListOffers count = %d, want 2 (%#v)", len(items), items)
	}
	empty, err := svc.ListOffers(ctx, riderB, cityB.cityID)
	if err != nil {
		t.Fatalf("ListOffers empty: %v", err)
	}
	if empty == nil || len(empty) != 0 {
		t.Fatalf("ListOffers empty = %#v, want non-nil empty slice", empty)
	}

	// AcceptOffer precedence and error mapping.
	if _, err := svc.AcceptOffer(ctx, riderA, cityA.cityID, "77777777-7777-4777-8777-777777777777"); !errors.Is(err, ErrOfferNotFound) {
		t.Fatalf("missing offer err = %v, want ErrOfferNotFound", err)
	}
	if _, err := svc.AcceptOffer(ctx, riderA, cityA.cityID, revokedOffer); !errors.Is(err, ErrOfferRevoked) {
		t.Fatalf("revoked offer err = %v, want ErrOfferRevoked", err)
	}
	if _, err := svc.AcceptOffer(ctx, riderA, cityA.cityID, expiredOffer); !errors.Is(err, ErrOfferExpired) {
		t.Fatalf("expired offer err = %v, want ErrOfferExpired", err)
	}
	if _, err := svc.AcceptOffer(ctx, riderA, cityA.cityID, cancelledOrderOffer); !errors.Is(err, ErrOfferConflict) {
		t.Fatalf("cancelled order offer err = %v, want ErrOfferConflict", err)
	}
	// Ownership checked before offer state: riderB gets ErrOfferConflict even on revoked offer.
	if _, err := svc.AcceptOffer(ctx, riderB, cityB.cityID, revokedOffer); !errors.Is(err, ErrOfferConflict) {
		t.Fatalf("other rider on revoked offer err = %v, want ErrOfferConflict", err)
	}

	// Cancelled order with an expired OFFERED row still lazily expires without re-enqueue.
	enq := &fakeEnqueuer{}
	svcWithEnq := NewOfferService(NewOfferStore(env.pool)).WithEnqueuer(enq)
	orderCancelled2 := env.seedOrder(t, cityA, "of-cancelled-expired", types.StatusCancelled)
	expiredCancelledOffer := env.insertOfferDirect(t, orderCancelled2, riderA, types.OfferOffered, -2*time.Second, nil)
	if _, err := svcWithEnq.AcceptOffer(ctx, riderA, cityA.cityID, expiredCancelledOffer); !errors.Is(err, ErrOfferExpired) {
		t.Fatalf("expired offer on cancelled order err = %v, want ErrOfferExpired", err)
	}
	if got := enq.snapshot(); len(got) != 0 {
		t.Fatalf("unexpected reenqueue for cancelled order: %#v", got)
	}
}
