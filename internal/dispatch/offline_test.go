package dispatch

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"github.com/jainprakhar845/tomato/internal/config"
	platformredis "github.com/jainprakhar845/tomato/internal/platform/redis"
	"github.com/jainprakhar845/tomato/internal/riders"
	"github.com/jainprakhar845/tomato/internal/testutil"
	"github.com/jainprakhar845/tomato/internal/types"
)

type riderState struct {
	isOnline bool
	epoch    int64
}

func readRiderState(t *testing.T, env offerTestEnv, riderID string) riderState {
	t.Helper()
	var st riderState
	if err := env.pool.QueryRow(context.Background(), `
SELECT is_online, online_epoch
FROM riders
WHERE id = $1`, riderID).Scan(&st.isOnline, &st.epoch); err != nil {
		t.Fatalf("read rider %s state: %v", riderID, err)
	}
	return st
}

func cleanupRiderRedis(t *testing.T, rdb *goredis.Client, cityID string, riderIDs ...string) {
	t.Helper()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = rdb.ZRem(ctx, platformredis.GeoRidersKey(cityID), anySlice(riderIDs)...).Err()
		keys := make([]string, 0, len(riderIDs)*2)
		for _, id := range riderIDs {
			keys = append(keys, platformredis.PingKey(id), platformredis.PosKey(id))
		}
		if len(keys) > 0 {
			_ = rdb.Del(ctx, keys...).Err()
		}
	})
}

func anySlice(ss []string) []any {
	out := make([]any, len(ss))
	for i, s := range ss {
		out[i] = s
	}
	return out
}

type interceptingPresence struct {
	base            *platformredis.RiderLocationStore
	afterFindHook   func(missing []string)
	findErr         error
	removeErrFor    map[string]error
	mu              sync.Mutex
	removeCalls     []string
	findCalledCount int
}

func (p *interceptingPresence) FindMissingPings(ctx context.Context, riderIDs []string, batchSize int) ([]string, error) {
	p.mu.Lock()
	p.findCalledCount++
	p.mu.Unlock()
	if p.findErr != nil {
		return nil, p.findErr
	}
	missing, err := p.base.FindMissingPings(ctx, riderIDs, batchSize)
	if err != nil {
		return nil, err
	}
	if p.afterFindHook != nil {
		p.afterFindHook(missing)
	}
	return missing, nil
}

func (p *interceptingPresence) RemoveFromGeo(ctx context.Context, cityID, riderID string) error {
	p.mu.Lock()
	p.removeCalls = append(p.removeCalls, riderID)
	err := p.removeErrFor[riderID]
	p.mu.Unlock()
	if err != nil {
		return err
	}
	return p.base.RemoveFromGeo(ctx, cityID, riderID)
}

func (p *interceptingPresence) RemoveFromGeoIfPingMissing(ctx context.Context, cityID, riderID string) (bool, error) {
	return p.base.RemoveFromGeoIfPingMissing(ctx, cityID, riderID)
}

func (p *interceptingPresence) removed() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]string, len(p.removeCalls))
	copy(out, p.removeCalls)
	return out
}

type failingMarkOfflineStore struct {
	base    *OfflineStore
	failFor map[string]error
}

func (s *failingMarkOfflineStore) ListOnlineRidersBatch(ctx context.Context, afterID string, limit int) ([]OnlineRider, error) {
	return s.base.ListOnlineRidersBatch(ctx, afterID, limit)
}

func (s *failingMarkOfflineStore) MarkOffline(ctx context.Context, riderID string, expectedEpoch int64) (bool, error) {
	if err := s.failFor[riderID]; err != nil {
		return false, err
	}
	return s.base.MarkOffline(ctx, riderID, expectedEpoch)
}

func (s *failingMarkOfflineStore) ListPendingGeoCleanups(ctx context.Context, afterID string, limit int) ([]GeoCleanup, error) {
	return s.base.ListPendingGeoCleanups(ctx, afterID, limit)
}

func (s *failingMarkOfflineStore) DeletePendingGeoCleanup(ctx context.Context, riderID string) error {
	return s.base.DeletePendingGeoCleanup(ctx, riderID)
}

// R30: a ping arriving between the offline sweep's Redis check and its Postgres
// CAS increments online_epoch so the sweep matches 0 rows, keeps the rider
// online in Postgres, and does not remove them from Redis GEO. Also covers the
// Redis-flush case where the rider was already is_online=true when the ping
// key disappeared.
func TestOnlineFlag_SweepVsPingRace(t *testing.T) {
	env := newOfferTestEnv(t)
	rdb := testutil.Redis(t)
	ctx := context.Background()

	city := env.seedCity(t, "R30City")
	// Start online in Postgres with NO ping: key in Redis (simulates either an
	// expired ping key or a Redis flush where the rider is still is_online=true).
	riderID := env.seedRider(t, city.cityID, 2, true)
	cleanupRiderRedis(t, rdb, city.cityID, riderID)

	before := readRiderState(t, env, riderID)
	if !before.isOnline || before.epoch != 0 {
		t.Fatalf("initial rider state = %+v, want {isOnline:true epoch:0}", before)
	}

	locStore := platformredis.NewRiderLocationStore(rdb).WithPingTTL(30 * time.Second)
	riderSvc := riders.NewService(riders.NewStore(env.pool), locStore)

	var pingErr error
	var hooked atomic.Bool
	presence := &interceptingPresence{
		base: locStore,
		afterFindHook: func(missing []string) {
			if len(missing) != 1 || missing[0] != riderID || !hooked.CompareAndSwap(false, true) {
				return
			}
			// Simulate the ping landing after Redis EXISTS saw no key and before
			// the sweeper executes UPDATE riders SET is_online = false ...
			pingErr = riderSvc.RecordLocation(ctx, city.cityID, riderID, 12.9710, 77.5910)
		},
	}

	sweeper := NewOfflineSweeper(env.pool, presence)
	marked, err := sweeper.SweepOnce(ctx)
	if err != nil {
		t.Fatalf("SweepOnce: %v", err)
	}
	if !hooked.Load() {
		t.Fatal("expected ping hook to run after FindMissingPings")
	}
	if pingErr != nil {
		t.Fatalf("concurrent RecordLocation: %v", pingErr)
	}
	if marked != 0 {
		t.Fatalf("markedOffline = %d, want 0 (CAS must fail against newer ping epoch)", marked)
	}

	after := readRiderState(t, env, riderID)
	if !after.isOnline {
		t.Fatalf("after race rider is_online = false, want true")
	}
	if after.epoch != before.epoch+1 {
		t.Fatalf("after race online_epoch = %d, want %d", after.epoch, before.epoch+1)
	}
	if got := presence.removed(); len(got) != 0 {
		t.Fatalf("RemoveFromGeo called for %v, want none", got)
	}
	if err := rdb.ZScore(ctx, platformredis.GeoRidersKey(city.cityID), riderID).Err(); err != nil {
		t.Fatalf("rider missing from GEO set after losing sweep CAS: %v", err)
	}
}

// R31: a rider who stops pinging past RIDER_OFFLINE_SECONDS is marked offline in
// Postgres, removed from Redis GEO, keeps pos:, and is not offered new orders.
func TestOfflineRule(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://unused:unused@localhost:5432/unused")
	t.Setenv("JWT_SECRET", "test-secret")
	t.Setenv("RIDER_OFFLINE_SECONDS", "1")
	cfg, err := config.Load()
	if err != nil {
		t.Fatalf("config.Load: %v", err)
	}
	if cfg.RiderOffline != time.Second {
		t.Fatalf("cfg.RiderOffline = %v, want 1s", cfg.RiderOffline)
	}

	env := newOfferTestEnv(t)
	rdb := testutil.Redis(t)
	ctx := context.Background()

	city := env.seedCity(t, "R31City")
	riderID := env.seedRider(t, city.cityID, 2, false)
	cleanupRiderRedis(t, rdb, city.cityID, riderID)

	locStore := platformredis.NewRiderLocationStore(rdb).WithPingTTL(cfg.RiderOffline)
	riderSvc := riders.NewService(riders.NewStore(env.pool), locStore)

	if err := riderSvc.RecordLocation(ctx, city.cityID, riderID, 12.9710, 77.5910); err != nil {
		t.Fatalf("RecordLocation: %v", err)
	}
	if st := readRiderState(t, env, riderID); !st.isOnline {
		t.Fatalf("rider should be online after ping, got %+v", st)
	}
	if err := rdb.ZScore(ctx, platformredis.GeoRidersKey(city.cityID), riderID).Err(); err != nil {
		t.Fatalf("rider missing from GEO set after ping: %v", err)
	}

	// Wait until the 1s ping key expires.
	waitForCondition(t, 4*time.Second, "ping key expiry", func() bool {
		return rdb.Exists(ctx, platformredis.PingKey(riderID)).Val() == 0
	})

	sweeper := NewOfflineSweeper(env.pool, locStore)
	marked, err := sweeper.SweepOnce(ctx)
	if err != nil {
		t.Fatalf("SweepOnce: %v", err)
	}
	if marked != 1 {
		t.Fatalf("markedOffline = %d, want 1", marked)
	}

	if st := readRiderState(t, env, riderID); st.isOnline {
		t.Fatalf("rider should be offline after silence, got %+v", st)
	}
	if err := rdb.ZScore(ctx, platformredis.GeoRidersKey(city.cityID), riderID).Err(); !errors.Is(err, goredis.Nil) {
		t.Fatalf("offline rider still in GEO set: err=%v", err)
	}
	if exists := rdb.Exists(ctx, platformredis.PosKey(riderID)).Val(); exists != 1 {
		t.Fatalf("pos key count after offline sweep = %d, want 1 (must be preserved)", exists)
	}

	// Dispatch a READY order: the offline rider must not be offered it.
	stream, group := isolatedStreamGroup(t)
	t.Cleanup(func() { _ = rdb.Del(context.Background(), stream).Err() })
	orderID := env.seedOrder(t, city, "r31-order", types.StatusReady)

	offerSvc := NewOfferService(NewOfferStore(env.pool))
	worker := NewWorker(platformredis.NewDispatchConsumer(rdb), NewWorkerStore(env.pool), offerSvc).
		WithStream(stream).
		WithGroup(group).
		WithWorkerCount(1).
		WithReadBlock(50 * time.Millisecond)
	if err := worker.EnsureGroup(ctx); err != nil {
		t.Fatalf("EnsureGroup: %v", err)
	}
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

	waitForCondition(t, 5*time.Second, "job ACKed with no offer created", func() bool {
		pending, err := rdb.XPending(ctx, stream, group).Result()
		return err == nil && pending.Count == 0
	})

	var offerCount int
	if err := env.pool.QueryRow(ctx, `SELECT count(*) FROM offers WHERE order_id = $1`, orderID).Scan(&offerCount); err != nil {
		t.Fatalf("count offers: %v", err)
	}
	if offerCount != 0 {
		t.Fatalf("offerCount = %d, want 0 for offline rider", offerCount)
	}
}

func TestOfflineSweeper_RedisErrorDoesNotMarkOffline(t *testing.T) {
	env := newOfferTestEnv(t)
	rdb := testutil.Redis(t)
	ctx := context.Background()

	city := env.seedCity(t, "RedisErrCity")
	riderID := env.seedRider(t, city.cityID, 2, true)
	cleanupRiderRedis(t, rdb, city.cityID, riderID)

	locStore := platformredis.NewRiderLocationStore(rdb)
	if _, err := locStore.RecordPing(ctx, city.cityID, riderID, 12.97, 77.59, time.Now()); err != nil {
		t.Fatalf("RecordPing: %v", err)
	}

	wantErr := errors.New("redis unavailable")
	presence := &interceptingPresence{base: locStore, findErr: wantErr}
	marked, err := NewOfflineSweeper(env.pool, presence).SweepOnce(ctx)
	if !errors.Is(err, wantErr) {
		t.Fatalf("SweepOnce err = %v, want %v", err, wantErr)
	}
	if marked != 0 {
		t.Fatalf("markedOffline = %d, want 0", marked)
	}
	if st := readRiderState(t, env, riderID); !st.isOnline {
		t.Fatalf("rider marked offline despite Redis error: %+v", st)
	}
	if got := presence.removed(); len(got) != 0 {
		t.Fatalf("RemoveFromGeo called for %v, want none", got)
	}
}

func TestOfflineSweeper_MarkOfflineErrorDoesNotRemoveGeo(t *testing.T) {
	env := newOfferTestEnv(t)
	rdb := testutil.Redis(t)
	ctx := context.Background()

	city := env.seedCity(t, "PgErrCity")
	rFail := env.seedRider(t, city.cityID, 2, true)
	rOK := env.seedRider(t, city.cityID, 2, true)
	cleanupRiderRedis(t, rdb, city.cityID, rFail, rOK)

	locStore := platformredis.NewRiderLocationStore(rdb)
	for _, id := range []string{rFail, rOK} {
		if _, err := locStore.RecordPing(ctx, city.cityID, id, 12.97, 77.59, time.Now()); err != nil {
			t.Fatalf("RecordPing %s: %v", id, err)
		}
		if err := locStore.ClearPing(ctx, id); err != nil {
			t.Fatalf("ClearPing %s: %v", id, err)
		}
	}

	wantErr := errors.New("postgres write failed")
	store := &failingMarkOfflineStore{
		base:    NewOfflineStore(env.pool),
		failFor: map[string]error{rFail: wantErr},
	}
	presence := &interceptingPresence{base: locStore}

	marked, err := newOfflineSweeperWithDeps(store, presence).SweepOnce(ctx)
	if !errors.Is(err, wantErr) {
		t.Fatalf("SweepOnce err = %v, want %v", err, wantErr)
	}
	if marked != 1 {
		t.Fatalf("markedOffline = %d, want 1 (other silent rider still swept)", marked)
	}
	if !readRiderState(t, env, rFail).isOnline {
		t.Fatal("failed rider should remain online")
	}
	if readRiderState(t, env, rOK).isOnline {
		t.Fatal("healthy silent rider should be marked offline")
	}
	if err := rdb.ZScore(ctx, platformredis.GeoRidersKey(city.cityID), rFail).Err(); err != nil {
		t.Fatalf("failed rider removed from GEO set: %v", err)
	}
	if err := rdb.ZScore(ctx, platformredis.GeoRidersKey(city.cityID), rOK).Err(); !errors.Is(err, goredis.Nil) {
		t.Fatalf("swept rider still in GEO set: err=%v", err)
	}
}

func TestOfflineSweeper_RemoveFromGeoErrorContinuesAndReports(t *testing.T) {
	env := newOfferTestEnv(t)
	rdb := testutil.Redis(t)
	ctx := context.Background()

	city := env.seedCity(t, "GeoErrCity")
	rFail := env.seedRider(t, city.cityID, 2, true)
	rOK := env.seedRider(t, city.cityID, 2, true)
	cleanupRiderRedis(t, rdb, city.cityID, rFail, rOK)

	locStore := platformredis.NewRiderLocationStore(rdb)
	for _, id := range []string{rFail, rOK} {
		if _, err := locStore.RecordPing(ctx, city.cityID, id, 12.97, 77.59, time.Now()); err != nil {
			t.Fatalf("RecordPing %s: %v", id, err)
		}
		if err := locStore.ClearPing(ctx, id); err != nil {
			t.Fatalf("ClearPing %s: %v", id, err)
		}
	}

	wantErr := errors.New("zrem failed")
	presence := &interceptingPresence{
		base:         locStore,
		removeErrFor: map[string]error{rFail: wantErr},
	}

	marked, err := NewOfflineSweeper(env.pool, presence).SweepOnce(ctx)
	if !errors.Is(err, wantErr) {
		t.Fatalf("SweepOnce err = %v, want %v", err, wantErr)
	}
	if marked != 2 {
		t.Fatalf("markedOffline = %d, want 2", marked)
	}
	if readRiderState(t, env, rFail).isOnline || readRiderState(t, env, rOK).isOnline {
		t.Fatal("both silent riders should be offline in Postgres")
	}
	if err := rdb.ZScore(ctx, platformredis.GeoRidersKey(city.cityID), rOK).Err(); !errors.Is(err, goredis.Nil) {
		t.Fatalf("second rider still in GEO set after first rider's ZREM failed: err=%v", err)
	}
}

func TestOfflineSweeper_RetriesFailedGeoRemoval(t *testing.T) {
	env := newOfferTestEnv(t)
	rdb := testutil.Redis(t)
	ctx := context.Background()

	city := env.seedCity(t, "GeoRetryCity")
	rFail := env.seedRider(t, city.cityID, 2, true)
	rOK := env.seedRider(t, city.cityID, 2, true)
	cleanupRiderRedis(t, rdb, city.cityID, rFail, rOK)

	locStore := platformredis.NewRiderLocationStore(rdb)
	for _, id := range []string{rFail, rOK} {
		if _, err := locStore.RecordPing(ctx, city.cityID, id, 12.97, 77.59, time.Now()); err != nil {
			t.Fatalf("RecordPing %s: %v", id, err)
		}
		if err := locStore.ClearPing(ctx, id); err != nil {
			t.Fatalf("ClearPing %s: %v", id, err)
		}
	}

	wantErr := errors.New("zrem failed")
	failing := &interceptingPresence{
		base:         locStore,
		removeErrFor: map[string]error{rFail: wantErr},
	}
	marked, err := NewOfflineSweeper(env.pool, failing).SweepOnce(ctx)
	if !errors.Is(err, wantErr) {
		t.Fatalf("first SweepOnce err = %v, want %v", err, wantErr)
	}
	if marked != 2 {
		t.Fatalf("first markedOffline = %d, want 2", marked)
	}
	if err := rdb.ZScore(ctx, platformredis.GeoRidersKey(city.cityID), rFail).Err(); err != nil {
		t.Fatalf("failed removal rider unexpectedly gone from GEO: %v", err)
	}
	var pending int
	if err := env.pool.QueryRow(ctx, `SELECT count(*) FROM rider_geo_cleanup WHERE rider_id = $1`, rFail).Scan(&pending); err != nil {
		t.Fatalf("count pending cleanup: %v", err)
	}
	if pending != 1 {
		t.Fatalf("pending cleanup rows for failed rider = %d, want 1", pending)
	}

	// The next sweep must finish the durable cleanup even though the rider is
	// no longer is_online = true.
	marked, err = NewOfflineSweeper(env.pool, locStore).SweepOnce(ctx)
	if err != nil {
		t.Fatalf("second SweepOnce: %v", err)
	}
	if marked != 0 {
		t.Fatalf("second markedOffline = %d, want 0", marked)
	}
	if err := rdb.ZScore(ctx, platformredis.GeoRidersKey(city.cityID), rFail).Err(); !errors.Is(err, goredis.Nil) {
		t.Fatalf("rider still in GEO after retry: %v", err)
	}
	var remaining int
	if err := env.pool.QueryRow(ctx, `SELECT count(*) FROM rider_geo_cleanup`).Scan(&remaining); err != nil {
		t.Fatalf("count remaining cleanup rows: %v", err)
	}
	if remaining != 0 {
		t.Fatalf("remaining cleanup rows = %d, want 0", remaining)
	}
	if readRiderState(t, env, rFail).isOnline || readRiderState(t, env, rOK).isOnline {
		t.Fatal("both swept riders should remain offline")
	}
}

func TestOfflineSweeper_ActiveAndAlreadyOfflineRidersUntouched(t *testing.T) {
	env := newOfferTestEnv(t)
	rdb := testutil.Redis(t)
	ctx := context.Background()

	city := env.seedCity(t, "UntouchedCity")
	rActive := env.seedRider(t, city.cityID, 2, true)
	rOffline := env.seedRider(t, city.cityID, 2, false)
	cleanupRiderRedis(t, rdb, city.cityID, rActive, rOffline)

	locStore := platformredis.NewRiderLocationStore(rdb).WithPingTTL(30 * time.Second)
	if _, err := locStore.RecordPing(ctx, city.cityID, rActive, 12.97, 77.59, time.Now()); err != nil {
		t.Fatalf("RecordPing active: %v", err)
	}
	// Put already-offline rider in GEO manually to prove sweep ignores is_online=false.
	if err := rdb.GeoAdd(ctx, platformredis.GeoRidersKey(city.cityID), &goredis.GeoLocation{
		Name: rOffline, Latitude: 12.97, Longitude: 77.59,
	}).Err(); err != nil {
		t.Fatalf("GeoAdd offline rider: %v", err)
	}

	beforeActive := readRiderState(t, env, rActive)
	presence := &interceptingPresence{base: locStore}

	marked, err := NewOfflineSweeper(env.pool, presence).SweepOnce(ctx)
	if err != nil {
		t.Fatalf("SweepOnce: %v", err)
	}
	if marked != 0 {
		t.Fatalf("markedOffline = %d, want 0", marked)
	}
	if after := readRiderState(t, env, rActive); after != beforeActive {
		t.Fatalf("active rider state changed: before=%+v after=%+v", beforeActive, after)
	}
	if got := presence.removed(); len(got) != 0 {
		t.Fatalf("RemoveFromGeo called for %v, want none", got)
	}
	if err := rdb.ZScore(ctx, platformredis.GeoRidersKey(city.cityID), rActive).Err(); err != nil {
		t.Fatalf("active rider missing from GEO: %v", err)
	}
	if err := rdb.ZScore(ctx, platformredis.GeoRidersKey(city.cityID), rOffline).Err(); err != nil {
		t.Fatalf("already-offline rider should not be touched by sweep: %v", err)
	}
}

func TestOfflineSweeper_MultiBatchAndConcurrentSweepers(t *testing.T) {
	env := newOfferTestEnv(t)
	rdb := testutil.Redis(t)
	ctx := context.Background()

	city := env.seedCity(t, "ConcurrentSweepCity")
	locStore := platformredis.NewRiderLocationStore(rdb).WithPingTTL(30 * time.Second)

	const total = 7
	silent := make([]string, 0, 5)
	fresh := make([]string, 0, 2)
	all := make([]string, 0, total)
	for i := 0; i < total; i++ {
		id := env.seedRider(t, city.cityID, 2, true)
		all = append(all, id)
		if _, err := locStore.RecordPing(ctx, city.cityID, id, 12.97+float64(i)*0.001, 77.59, time.Now()); err != nil {
			t.Fatalf("RecordPing %d: %v", i, err)
		}
		if i < 5 {
			silent = append(silent, id)
			if err := locStore.ClearPing(ctx, id); err != nil {
				t.Fatalf("ClearPing %d: %v", i, err)
			}
		} else {
			fresh = append(fresh, id)
		}
	}
	cleanupRiderRedis(t, rdb, city.cityID, all...)

	s1 := NewOfflineSweeper(env.pool, locStore).WithBatchSize(2)
	s2 := NewOfflineSweeper(env.pool, locStore).WithBatchSize(2)

	start := make(chan struct{})
	var (
		wg          sync.WaitGroup
		totalMarked atomic.Int64
		errs        = make(chan error, 2)
	)
	for _, sw := range []*OfflineSweeper{s1, s2} {
		wg.Add(1)
		go func(s *OfflineSweeper) {
			defer wg.Done()
			<-start
			n, err := s.SweepOnce(ctx)
			totalMarked.Add(int64(n))
			errs <- err
		}(sw)
	}
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent SweepOnce: %v", err)
		}
	}
	if int(totalMarked.Load()) != len(silent) {
		t.Fatalf("total markedOffline = %d, want %d (CAS must prevent double-count)", totalMarked.Load(), len(silent))
	}
	for _, id := range silent {
		if readRiderState(t, env, id).isOnline {
			t.Fatalf("silent rider %s still online", id)
		}
		if err := rdb.ZScore(ctx, platformredis.GeoRidersKey(city.cityID), id).Err(); !errors.Is(err, goredis.Nil) {
			t.Fatalf("silent rider %s still in GEO: err=%v", id, err)
		}
	}
	for _, id := range fresh {
		if !readRiderState(t, env, id).isOnline {
			t.Fatalf("fresh rider %s marked offline", id)
		}
		if err := rdb.ZScore(ctx, platformredis.GeoRidersKey(city.cityID), id).Err(); err != nil {
			t.Fatalf("fresh rider %s missing from GEO: %v", id, err)
		}
	}
}

func TestOfflineSweeper_NilDepsReturnError(t *testing.T) {
	ctx := context.Background()
	var nilSweeper *OfflineSweeper
	if _, err := nilSweeper.SweepOnce(ctx); err == nil {
		t.Fatal("nil sweeper SweepOnce error = nil, want error")
	}
	if _, err := NewOfflineSweeper(nil, nil).SweepOnce(ctx); err == nil {
		t.Fatal("nil deps SweepOnce error = nil, want error")
	}
	var nilStore *OfflineStore
	if _, err := nilStore.ListOnlineRidersBatch(ctx, "", 10); err == nil {
		t.Fatal("nil store ListOnlineRidersBatch error = nil, want error")
	}
	if _, err := nilStore.MarkOffline(ctx, fmt.Sprint("id"), 0); err == nil {
		t.Fatal("nil store MarkOffline error = nil, want error")
	}
}
