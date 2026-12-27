package dispatch

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/jainprakhar845/tomato/internal/orders"
	platformredis "github.com/jainprakhar845/tomato/internal/platform/redis"
	"github.com/jainprakhar845/tomato/internal/testutil"
	"github.com/jainprakhar845/tomato/internal/types"
)

func isDeadlockErr(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "40P01"
}

// R16: the offer-expiry sweep runs concurrently with a storm of accepts across
// already-expired, borderline-TTL, and long-TTL offers. No order ever gets two
// assignments, no valid accept is lost, and no deadlocks occur.
func TestSweepVsAccept_Storm(t *testing.T) {
	env := newOfferTestEnv(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	city := env.seedCity(t, "R16StormCity")

	const (
		expiredCount    = 10
		validCount      = 10
		borderlineCount = 10
		totalOrders     = expiredCount + validCount + borderlineCount
		acceptsPerOffer = 3
		sweeperCount    = 4
	)

	type offerCase struct {
		kind    string
		orderID string
		riderID string
		offerID string
		delay   time.Duration
	}

	cases := make([]offerCase, 0, totalOrders)
	for i := 0; i < expiredCount; i++ {
		riderID := env.seedRider(t, city.cityID, 2, true)
		orderID := env.seedOrder(t, city, fmt.Sprintf("r16-expired-%d", i), types.StatusReady)
		offerID := env.insertOfferDirect(t, orderID, riderID, types.OfferOffered, -50*time.Millisecond, nil)
		cases = append(cases, offerCase{kind: "expired", orderID: orderID, riderID: riderID, offerID: offerID})
	}
	for i := 0; i < validCount; i++ {
		riderID := env.seedRider(t, city.cityID, 2, true)
		orderID := env.seedOrder(t, city, fmt.Sprintf("r16-valid-%d", i), types.StatusReady)
		offerID := env.insertOfferDirect(t, orderID, riderID, types.OfferOffered, 30*time.Second, nil)
		cases = append(cases, offerCase{kind: "valid", orderID: orderID, riderID: riderID, offerID: offerID})
	}
	for i := 0; i < borderlineCount; i++ {
		riderID := env.seedRider(t, city.cityID, 2, true)
		orderID := env.seedOrder(t, city, fmt.Sprintf("r16-border-%d", i), types.StatusReady)
		offerID := env.insertOfferDirect(t, orderID, riderID, types.OfferOffered, 150*time.Millisecond, nil)
		// Stagger borderline accepts across the 150 ms DB-clock expiry boundary
		// so accepts and expiry sweeps collide directly.
		delay := time.Duration(80+i*15) * time.Millisecond
		cases = append(cases, offerCase{kind: "borderline", orderID: orderID, riderID: riderID, offerID: offerID, delay: delay})
	}

	enq := &fakeEnqueuer{}
	offerSvc := NewOfferService(NewOfferStore(env.pool)).WithEnqueuer(enq)

	start := make(chan struct{})
	stopSweepers := make(chan struct{})
	errCh := make(chan error, totalOrders*acceptsPerOffer+sweeperCount+1)
	successes := make([]atomic.Int64, totalOrders)

	var sweepWG sync.WaitGroup
	for s := 0; s < sweeperCount; s++ {
		sweepWG.Add(1)
		go func(idx int) {
			defer sweepWG.Done()
			sw := NewOfferExpirySweeper(env.pool, enq).WithBatchSize(5)
			<-start
			for {
				select {
				case <-stopSweepers:
					return
				default:
				}
				if _, err := sw.SweepOnce(ctx); err != nil {
					errCh <- fmt.Errorf("sweeper %d: %w", idx, err)
					return
				}
				time.Sleep(5 * time.Millisecond)
			}
		}(s)
	}

	var acceptWG sync.WaitGroup
	for i, c := range cases {
		for a := 0; a < acceptsPerOffer; a++ {
			acceptWG.Add(1)
			go func(idx, attempt int, oc offerCase) {
				defer acceptWG.Done()
				<-start
				if oc.delay > 0 {
					timer := time.NewTimer(oc.delay)
					defer timer.Stop()
					select {
					case <-timer.C:
					case <-ctx.Done():
						errCh <- fmt.Errorf("%s[%d] attempt %d cancelled: %w", oc.kind, idx, attempt, ctx.Err())
						return
					}
				}
				_, err := offerSvc.AcceptOffer(ctx, oc.riderID, city.cityID, oc.offerID)
				if err == nil {
					successes[idx].Add(1)
					return
				}
				if isDeadlockErr(err) {
					errCh <- fmt.Errorf("deadlock on %s[%d] attempt %d: %w", oc.kind, idx, attempt, err)
					return
				}
				if !errors.Is(err, ErrOfferExpired) && !errors.Is(err, ErrOfferConflict) {
					errCh <- fmt.Errorf("unexpected error on %s[%d] attempt %d: %w", oc.kind, idx, attempt, err)
				}
			}(i, a, c)
		}
	}

	close(start)
	acceptWG.Wait()
	close(stopSweepers)
	sweepWG.Wait()

	// One final sweep ensures any borderline offer that expired during the
	// storm is transitioned cleanly if not already closed.
	finalWaitDeadline := time.Now().Add(500 * time.Millisecond)
	for {
		var pendingExpired int
		if err := env.pool.QueryRow(ctx, `
SELECT count(*) FROM offers WHERE status = 'OFFERED' AND expires_at <= now()`).Scan(&pendingExpired); err != nil {
			t.Fatalf("count pending expired: %v", err)
		}
		if pendingExpired == 0 || time.Now().After(finalWaitDeadline) {
			break
		}
		if _, err := NewOfferExpirySweeper(env.pool, enq).SweepOnce(ctx); err != nil {
			t.Fatalf("final SweepOnce: %v", err)
		}
	}

	close(errCh)
	for err := range errCh {
		t.Errorf("storm error: %v", err)
	}
	if t.Failed() {
		t.FailNow()
	}

	// Global invariant: no order ever has more than one assignment row.
	var multiAssignOrders int
	if err := env.pool.QueryRow(ctx, `
SELECT count(*)
FROM (
  SELECT order_id
  FROM assignments
  GROUP BY order_id
  HAVING count(*) > 1
) dup`).Scan(&multiAssignOrders); err != nil {
		t.Fatalf("check multi-assignment orders: %v", err)
	}
	if multiAssignOrders != 0 {
		t.Fatalf("orders with >1 assignment = %d, want 0", multiAssignOrders)
	}

	for i, c := range cases {
		var (
			offerStatus        string
			endedAt            *time.Time
			activeAssignmentID *string
			assignCount        int
			activeCount        int
			assignID           *string
		)
		if err := env.pool.QueryRow(ctx, `SELECT status, ended_at FROM offers WHERE id = $1`, c.offerID).Scan(&offerStatus, &endedAt); err != nil {
			t.Fatalf("query offer %s: %v", c.offerID, err)
		}
		if err := env.pool.QueryRow(ctx, `SELECT active_assignment_id FROM orders WHERE id = $1`, c.orderID).Scan(&activeAssignmentID); err != nil {
			t.Fatalf("query order %s: %v", c.orderID, err)
		}
		if err := env.pool.QueryRow(ctx, `
SELECT count(*), count(*) FILTER (WHERE status = 'ACTIVE'), max(id::text) FILTER (WHERE status = 'ACTIVE')
FROM assignments
WHERE order_id = $1`, c.orderID).Scan(&assignCount, &activeCount, &assignID); err != nil {
			t.Fatalf("query assignments for order %s: %v", c.orderID, err)
		}
		if assignCount > 1 || activeCount > 1 {
			t.Fatalf("%s[%d] order %s has assignCount=%d activeCount=%d, want <= 1", c.kind, i, c.orderID, assignCount, activeCount)
		}

		gotSuccess := successes[i].Load()
		switch c.kind {
		case "valid":
			if gotSuccess != 1 {
				t.Fatalf("valid[%d] accept successes = %d, want 1 (no valid accept lost)", i, gotSuccess)
			}
			if offerStatus != string(types.OfferAccepted) || activeCount != 1 {
				t.Fatalf("valid[%d] offer=%s activeCount=%d, want ACCEPTED and 1", i, offerStatus, activeCount)
			}
			if activeAssignmentID == nil || assignID == nil || *activeAssignmentID != *assignID {
				t.Fatalf("valid[%d] active_assignment_id=%v, want %v", i, activeAssignmentID, assignID)
			}
		case "expired":
			if gotSuccess != 0 {
				t.Fatalf("expired[%d] accept successes = %d, want 0", i, gotSuccess)
			}
			if offerStatus != string(types.OfferExpired) || endedAt == nil || assignCount != 0 || activeAssignmentID != nil {
				t.Fatalf("expired[%d] offer=%s endedAt=%v assignCount=%d activeAssignmentID=%v, want EXPIRED/non-nil/0/nil",
					i, offerStatus, endedAt, assignCount, activeAssignmentID)
			}
		case "borderline":
			if gotSuccess == 1 {
				if offerStatus != string(types.OfferAccepted) || activeCount != 1 || activeAssignmentID == nil || assignID == nil || *activeAssignmentID != *assignID {
					t.Fatalf("borderline[%d] accepted but state mismatch: offer=%s activeCount=%d activeAssignmentID=%v assignID=%v",
						i, offerStatus, activeCount, activeAssignmentID, assignID)
				}
			} else if gotSuccess == 0 {
				if offerStatus != string(types.OfferExpired) && offerStatus != string(types.OfferOffered) {
					t.Fatalf("borderline[%d] rejected with unexpected offer status %s", i, offerStatus)
				}
				if offerStatus == string(types.OfferExpired) && endedAt == nil {
					t.Fatalf("borderline[%d] EXPIRED offer missing ended_at", i)
				}
				if assignCount != 0 || activeAssignmentID != nil {
					t.Fatalf("borderline[%d] not accepted but assignCount=%d activeAssignmentID=%v", i, assignCount, activeAssignmentID)
				}
			} else {
				t.Fatalf("borderline[%d] accept successes = %d, want 0 or 1", i, gotSuccess)
			}
		}
	}
}

// R17: several dispatch workers, a reconciler, and concurrent rider acceptors
// process more READY orders than total rider capacity across both the 5 km and
// 10 km radii. Every order has at most one assignment, no rider exceeds
// capacity, all capacity slots are filled without leaks, and -race is clean.
func TestDispatch_MultiWorker_MultiOrder(t *testing.T) {
	env := newOfferTestEnv(t)
	rdb := testutil.Redis(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	stream, group := isolatedStreamGroup(t)
	t.Cleanup(func() { _ = rdb.Del(context.Background(), stream).Err() })

	city := env.seedCity(t, "R17MultiWorkerCity")

	// 12 riders: 4x cap 1, 4x cap 2, 4x cap 3 = 24 total capacity.
	// 9 within 5 km of (12.97, 77.59) and 3 between 5 km and 10 km (~6.7 km).
	capacities := []int{1, 1, 1, 1, 2, 2, 2, 2, 3, 3, 3, 3}
	const totalCapacity = 24
	const totalOrders = 30

	type riderInfo struct {
		id  string
		cap int
	}
	riders := make([]riderInfo, 0, len(capacities))
	for i, cap := range capacities {
		riderID := env.seedRider(t, city.cityID, cap, true)
		lat := 12.97 + float64(i)*0.003
		if i >= 9 {
			// ~6.7 km north: exercises the 10 km fallback radius concurrently.
			lat = 13.03 + float64(i-9)*0.003
		}
		seedGeoPing(t, rdb, city.cityID, riderID, lat, 77.59)
		riders = append(riders, riderInfo{id: riderID, cap: cap})
	}

	orderIDs := make([]string, 0, totalOrders)
	for i := 0; i < totalOrders; i++ {
		orderID := env.seedOrder(t, city, fmt.Sprintf("r17-order-%d", i), types.StatusReady)
		orderIDs = append(orderIDs, orderID)
	}

	offerSvc := NewOfferService(NewOfferStore(env.pool)).
		WithEnqueuer(platformredis.NewDispatchEnqueuer(rdb).WithStream(stream)).
		WithOfferTTL(30 * time.Second)
	consumer := platformredis.NewDispatchConsumer(rdb)
	workerStore := NewWorkerStore(env.pool)

	const numWorkers = 4
	workers := make([]*Worker, 0, numWorkers)
	for i := 0; i < numWorkers; i++ {
		w := NewWorker(consumer, workerStore, offerSvc).
			WithStream(stream).
			WithGroup(group).
			WithConsumerPrefix(fmt.Sprintf("r17-w%d", i)).
			WithWorkerCount(2).
			WithReadBlock(50 * time.Millisecond).
			WithErrorBackoff(25 * time.Millisecond)
		if err := w.EnsureGroup(ctx); err != nil {
			t.Fatalf("EnsureGroup worker %d: %v", i, err)
		}
		workers = append(workers, w)
	}

	reconciler := NewReconciler(env.pool, platformredis.NewDispatchEnqueuer(rdb).WithStream(stream)).
		WithInterval(150 * time.Millisecond).
		WithReenqueueCooldown(500 * time.Millisecond)

	// Enqueue all orders plus duplicate jobs for the first 10 orders.
	for i, orderID := range orderIDs {
		xaddJob(t, rdb, stream, orderID, city.cityID)
		if i < 10 {
			xaddJob(t, rdb, stream, orderID, city.cityID)
		}
	}

	runCtx, runCancel := context.WithCancel(ctx)
	reconcilerCtx, reconcilerCancel := context.WithCancel(runCtx)
	var (
		bgWG     sync.WaitGroup
		acceptWG sync.WaitGroup
		errCh    = make(chan error, 64)
	)
	for _, w := range workers {
		bgWG.Add(1)
		go func(wk *Worker) {
			defer bgWG.Done()
			wk.Run(runCtx)
		}(w)
	}
	bgWG.Add(1)
	go func() {
		defer bgWG.Done()
		reconciler.Run(reconcilerCtx)
	}()

	stopAcceptors := make(chan struct{})
	for _, r := range riders {
		acceptWG.Add(1)
		go func(ri riderInfo) {
			defer acceptWG.Done()
			ticker := time.NewTicker(15 * time.Millisecond)
			defer ticker.Stop()
			for {
				select {
				case <-stopAcceptors:
					return
				case <-runCtx.Done():
					return
				case <-ticker.C:
				}
				offers, err := offerSvc.ListOffers(runCtx, ri.id, city.cityID)
				if err != nil {
					if runCtx.Err() != nil {
						return
					}
					select {
					case errCh <- fmt.Errorf("ListOffers rider %s: %w", ri.id, err):
					default:
					}
					return
				}
				for _, off := range offers {
					if _, err := offerSvc.AcceptOffer(runCtx, ri.id, city.cityID, off.OfferID); err != nil {
						if runCtx.Err() != nil {
							return
						}
						if isDeadlockErr(err) || (!errors.Is(err, ErrOfferConflict) && !errors.Is(err, ErrOfferExpired) && !errors.Is(err, ErrCapacityExceeded)) {
							select {
							case errCh <- fmt.Errorf("AcceptOffer rider %s offer %s: %w", ri.id, off.OfferID, err):
							default:
							}
							return
						}
					}
				}
			}
		}(r)
	}

	waitForCondition(t, 20*time.Second, "all 24 rider capacity slots filled", func() bool {
		var active int
		if err := env.pool.QueryRow(ctx, `SELECT count(*) FROM assignments WHERE status = 'ACTIVE'`).Scan(&active); err != nil {
			return false
		}
		return active == totalCapacity
	})

	// Stop producing new jobs, let workers finish draining current stream jobs,
	// then stop acceptors and workers before reading final DB invariants.
	reconcilerCancel()
	waitForCondition(t, 10*time.Second, "dispatch stream pending drained", func() bool {
		pending, err := rdb.XPending(ctx, stream, group).Result()
		return err == nil && pending.Count == 0
	})
	close(stopAcceptors)
	acceptWG.Wait()
	runCancel()
	bgWG.Wait()

	close(errCh)
	for err := range errCh {
		t.Errorf("multi-worker error: %v", err)
	}
	if t.Failed() {
		t.FailNow()
	}

	var totalAssignments, activeAssignments, activeOffers int
	if err := env.pool.QueryRow(ctx, `
SELECT
  (SELECT count(*) FROM assignments),
  (SELECT count(*) FROM assignments WHERE status = 'ACTIVE'),
  (SELECT count(*) FROM offers WHERE status = 'OFFERED')`).Scan(&totalAssignments, &activeAssignments, &activeOffers); err != nil {
		t.Fatalf("query totals: %v", err)
	}
	if totalAssignments != totalCapacity || activeAssignments != totalCapacity || activeOffers != 0 {
		t.Fatalf("totals: assignments=%d active=%d activeOffers=%d, want %d/%d/0",
			totalAssignments, activeAssignments, activeOffers, totalCapacity, totalCapacity)
	}

	// No order may have more than one assignment or inconsistent active_assignment_id.
	var badOrders int
	if err := env.pool.QueryRow(ctx, `
SELECT count(*)
FROM orders o
LEFT JOIN (
  SELECT order_id, count(*) AS cnt, max(id::text) FILTER (WHERE status = 'ACTIVE') AS active_id
  FROM assignments
  GROUP BY order_id
) a ON a.order_id = o.id
WHERE COALESCE(a.cnt, 0) > 1
   OR (a.active_id IS NULL AND o.active_assignment_id IS NOT NULL)
   OR (a.active_id IS NOT NULL AND o.active_assignment_id::text IS DISTINCT FROM a.active_id)`).Scan(&badOrders); err != nil {
		t.Fatalf("check order assignment invariants: %v", err)
	}
	if badOrders != 0 {
		t.Fatalf("orders violating assignment invariants = %d, want 0", badOrders)
	}

	// No rider may exceed capacity (ACTIVE or ACTIVE + OFFERED).
	var overCapacity int
	if err := env.pool.QueryRow(ctx, `
SELECT count(*)
FROM riders r
WHERE (SELECT count(*) FROM assignments a WHERE a.rider_id = r.id AND a.status = 'ACTIVE') > r.capacity
   OR (
     (SELECT count(*) FROM assignments a WHERE a.rider_id = r.id AND a.status = 'ACTIVE') +
     (SELECT count(*) FROM offers f WHERE f.rider_id = r.id AND f.status = 'OFFERED')
   ) > r.capacity`).Scan(&overCapacity); err != nil {
		t.Fatalf("check rider capacity invariants: %v", err)
	}
	if overCapacity != 0 {
		t.Fatalf("riders over capacity = %d, want 0", overCapacity)
	}
}

// R19: orders in city A are never offered to riders in city B, even when city B
// riders share the exact restaurant coordinates, are closer, and remain idle
// after city A riders hit capacity (including 10 km fallback and forged jobs).
func TestMultiCity_Isolation(t *testing.T) {
	env := newOfferTestEnv(t)
	rdb := testutil.Redis(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	stream, group := isolatedStreamGroup(t)
	t.Cleanup(func() { _ = rdb.Del(context.Background(), stream).Err() })

	cityA := env.seedCity(t, "R19CityA")
	cityB := env.seedCity(t, "R19CityB")

	// Both restaurants share (12.97, 77.59). City B riders are much closer and
	// have generous idle capacity; city A riders are farther (one in 5 km, one
	// in 5-10 km) with total capacity 4.
	cityBRiders := make([]string, 0, 3)
	for i := 0; i < 3; i++ {
		riderID := env.seedRider(t, cityB.cityID, 5, true)
		seedGeoPing(t, rdb, cityB.cityID, riderID, 12.97+float64(i)*0.0001, 77.59)
		cityBRiders = append(cityBRiders, riderID)
	}

	riderA1 := env.seedRider(t, cityA.cityID, 2, true)
	riderA2 := env.seedRider(t, cityA.cityID, 2, true)
	seedGeoPing(t, rdb, cityA.cityID, riderA1, 12.988, 77.59) // ~2.0 km
	seedGeoPing(t, rdb, cityA.cityID, riderA2, 13.033, 77.59) // ~7.0 km (10 km radius)

	// 6 orders exceed city A's capacity (4), forcing 10 km searches and
	// deferrals while city B still has 15 free capacity slots right next door.
	const realOrderCount = 6
	for i := 0; i < realOrderCount; i++ {
		orderID := env.seedOrder(t, cityA, fmt.Sprintf("r19-a-%d", i), types.StatusReady)
		xaddJob(t, rdb, stream, orderID, cityA.cityID)
	}
	// Separate order delivered only via a forged city_id pointing at city B.
	forgedOrderID := env.seedOrder(t, cityA, "r19-a-forged", types.StatusReady)
	xaddJob(t, rdb, stream, forgedOrderID, cityB.cityID)

	offerSvc := NewOfferService(NewOfferStore(env.pool)).WithOfferTTL(30 * time.Second)
	worker := NewWorker(platformredis.NewDispatchConsumer(rdb), NewWorkerStore(env.pool), offerSvc).
		WithStream(stream).
		WithGroup(group).
		WithConsumerPrefix("r19-w").
		WithWorkerCount(4).
		WithReadBlock(50 * time.Millisecond).
		WithErrorBackoff(25 * time.Millisecond)
	if err := worker.EnsureGroup(ctx); err != nil {
		t.Fatalf("EnsureGroup: %v", err)
	}

	runCtx, runCancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		worker.Run(runCtx)
	}()

	waitForCondition(t, 10*time.Second, "all city A jobs processed and city A riders filled", func() bool {
		var offers int
		if err := env.pool.QueryRow(ctx, `SELECT count(*) FROM offers WHERE status = 'OFFERED'`).Scan(&offers); err != nil {
			return false
		}
		info, err := rdb.XPending(ctx, stream, group).Result()
		if err != nil {
			return false
		}
		length, err := rdb.XLen(ctx, stream).Result()
		if err != nil {
			return false
		}
		grpInfo, err := rdb.XInfoGroups(ctx, stream).Result()
		if err != nil || len(grpInfo) == 0 {
			return false
		}
		return offers == 4 && info.Count == 0 && length == realOrderCount+1 && grpInfo[0].Lag == 0
	})

	runCancel()
	<-done

	var crossCityOffers int
	if err := env.pool.QueryRow(ctx, `
SELECT count(*)
FROM offers f
JOIN orders o ON o.id = f.order_id
JOIN riders r ON r.id = f.rider_id
WHERE o.city_id <> r.city_id`).Scan(&crossCityOffers); err != nil {
		t.Fatalf("count cross-city offers: %v", err)
	}
	if crossCityOffers != 0 {
		t.Fatalf("cross-city offers = %d, want 0", crossCityOffers)
	}

	var totalOffers, forgedOffers int
	if err := env.pool.QueryRow(ctx, `
SELECT
  (SELECT count(*) FROM offers),
  (SELECT count(*) FROM offers WHERE order_id = $1)`, forgedOrderID).Scan(&totalOffers, &forgedOffers); err != nil {
		t.Fatalf("count offers: %v", err)
	}
	if totalOffers != 4 {
		t.Fatalf("total offers = %d, want 4 (only city A capacity)", totalOffers)
	}
	if forgedOffers != 0 {
		t.Fatalf("forged cross-city order offers = %d, want 0", forgedOffers)
	}

	for _, riderB := range cityBRiders {
		offers, err := offerSvc.ListOffers(ctx, riderB, cityB.cityID)
		if err != nil {
			t.Fatalf("ListOffers cityB rider %s: %v", riderB, err)
		}
		if len(offers) != 0 {
			t.Fatalf("cityB rider %s received offers %#v, want none", riderB, offers)
		}
	}
}

// R28: concurrent accepts and cancels (customer and admin) run in storms over
// shared orders and shared riders (exercising order -> offer -> rider ->
// assignment vs order -> offer -> assignment lock ordering). Every wave
// completes well within its timeout with zero deadlocks and consistent state.
func TestDeadlock_AcceptVsCancel_Storm(t *testing.T) {
	env := newOfferTestEnv(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	city := env.seedCity(t, "R28DeadlockCity")
	orderStore := orders.NewStore(env.pool)
	offerStore := NewOfferStore(env.pool)
	offerSvc := NewOfferService(offerStore)

	const (
		waves           = 4
		ordersPerWave   = 12
		sharedRiders    = 4
		acceptsPerOrder = 2
	)

	riders := make([]string, sharedRiders)
	for i := 0; i < sharedRiders; i++ {
		riders[i] = env.seedRider(t, city.cityID, 3, true)
	}

	for wave := 0; wave < waves; wave++ {
		type raceItem struct {
			orderID string
			riderID string
			offerID string
		}
		items := make([]raceItem, 0, ordersPerWave)
		for i := 0; i < ordersPerWave; i++ {
			riderID := riders[i%sharedRiders]
			orderID := env.seedOrder(t, city, fmt.Sprintf("r28-w%d-o%d", wave, i), types.StatusReady)
			offer, err := offerStore.CreateOffer(ctx, CreateOfferParams{
				OrderID:        orderID,
				ExpectedCityID: city.cityID,
				RiderID:        riderID,
				OfferTTL:       30 * time.Second,
			})
			if err != nil {
				t.Fatalf("wave %d CreateOffer order %d: %v", wave, i, err)
			}
			items = append(items, raceItem{orderID: orderID, riderID: riderID, offerID: offer.ID})
		}

		start := make(chan struct{})
		errCh := make(chan error, ordersPerWave*(acceptsPerOrder+2))
		var wg sync.WaitGroup
		for i, item := range items {
			// Two concurrent accepts for the same offer on a shared rider.
			for a := 0; a < acceptsPerOrder; a++ {
				wg.Add(1)
				go func(idx, attempt int, it raceItem) {
					defer wg.Done()
					<-start
					_, err := offerSvc.AcceptOffer(ctx, it.riderID, city.cityID, it.offerID)
					if err == nil {
						return
					}
					if isDeadlockErr(err) {
						errCh <- fmt.Errorf("wave %d order %d accept %d deadlock: %w", wave, idx, attempt, err)
						return
					}
					if !errors.Is(err, ErrOfferRevoked) && !errors.Is(err, ErrOfferConflict) && !errors.Is(err, ErrCapacityExceeded) {
						errCh <- fmt.Errorf("wave %d order %d accept %d unexpected: %w", wave, idx, attempt, err)
					}
				}(i, a, item)
			}

			// Concurrent customer cancel.
			wg.Add(1)
			go func(idx int, it raceItem) {
				defer wg.Done()
				<-start
				_, err := orderStore.CancelOrder(ctx, orders.CancelOrderParams{
					OrderID: it.orderID,
					Actor:   orders.ActorCustomer,
					ActorID: city.customerID,
				})
				if err == nil || errors.Is(err, orders.ErrIllegalTransition) {
					return
				}
				if isDeadlockErr(err) {
					errCh <- fmt.Errorf("wave %d order %d customer cancel deadlock: %w", wave, idx, err)
					return
				}
				errCh <- fmt.Errorf("wave %d order %d customer cancel unexpected: %w", wave, idx, err)
			}(i, item)

			// Concurrent admin cancel.
			wg.Add(1)
			go func(idx int, it raceItem) {
				defer wg.Done()
				<-start
				_, err := orderStore.CancelOrder(ctx, orders.CancelOrderParams{
					OrderID: it.orderID,
					Actor:   orders.ActorAdmin,
				})
				if err == nil || errors.Is(err, orders.ErrIllegalTransition) {
					return
				}
				if isDeadlockErr(err) {
					errCh <- fmt.Errorf("wave %d order %d admin cancel deadlock: %w", wave, idx, err)
					return
				}
				errCh <- fmt.Errorf("wave %d order %d admin cancel unexpected: %w", wave, idx, err)
			}(i, item)
		}

		close(start)
		wg.Wait()
		close(errCh)
		for err := range errCh {
			t.Errorf("deadlock storm error: %v", err)
		}
		if t.Failed() {
			t.FailNow()
		}

		for i, item := range items {
			var (
				orderStatus        string
				activeAssignmentID *string
				offerStatus        string
				revokeReason       *string
				assignCount        int
				activeAssignCount  int
				revokedAssignCount int
				outboxCount        int
			)
			if err := env.pool.QueryRow(ctx, `SELECT status, active_assignment_id FROM orders WHERE id = $1`, item.orderID).
				Scan(&orderStatus, &activeAssignmentID); err != nil {
				t.Fatalf("wave %d query order %d: %v", wave, i, err)
			}
			if err := env.pool.QueryRow(ctx, `SELECT status, revoke_reason FROM offers WHERE id = $1`, item.offerID).
				Scan(&offerStatus, &revokeReason); err != nil {
				t.Fatalf("wave %d query offer %d: %v", wave, i, err)
			}
			if err := env.pool.QueryRow(ctx, `
SELECT
  count(*),
  count(*) FILTER (WHERE status = 'ACTIVE'),
  count(*) FILTER (WHERE status = 'REVOKED')
FROM assignments
WHERE order_id = $1`, item.orderID).Scan(&assignCount, &activeAssignCount, &revokedAssignCount); err != nil {
				t.Fatalf("wave %d query assignments %d: %v", wave, i, err)
			}
			if err := env.pool.QueryRow(ctx, `
SELECT count(*) FROM notifications_outbox WHERE payload->>'order_id' = $1`, item.orderID).Scan(&outboxCount); err != nil {
				t.Fatalf("wave %d query outbox %d: %v", wave, i, err)
			}

			if orderStatus != string(types.StatusCancelled) || activeAssignmentID != nil || activeAssignCount != 0 {
				t.Fatalf("wave %d order %d: status=%s activeAssignmentID=%v activeAssignCount=%d, want CANCELLED/nil/0",
					wave, i, orderStatus, activeAssignmentID, activeAssignCount)
			}
			switch types.OfferStatus(offerStatus) {
			case types.OfferRevoked:
				if revokeReason == nil || *revokeReason != string(types.RevokeOrderCancelled) {
					t.Fatalf("wave %d order %d: revoked offer reason = %v, want ORDER_CANCELLED", wave, i, revokeReason)
				}
				if assignCount != 0 || outboxCount != 2 {
					t.Fatalf("wave %d order %d: cancel-won assignCount=%d outboxCount=%d, want 0 and 2", wave, i, assignCount, outboxCount)
				}
			case types.OfferAccepted:
				if assignCount != 1 || revokedAssignCount != 1 || outboxCount != 3 {
					t.Fatalf("wave %d order %d: accept-won assignCount=%d revokedAssignCount=%d outboxCount=%d, want 1/1/3",
						wave, i, assignCount, revokedAssignCount, outboxCount)
				}
			default:
				t.Fatalf("wave %d order %d: unexpected offer status %s", wave, i, offerStatus)
			}
		}
	}
}
