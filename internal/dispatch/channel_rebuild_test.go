package dispatch

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	platformredis "github.com/jainprakhar845/tomato/internal/platform/redis"
	"github.com/jainprakhar845/tomato/internal/testutil"
	"github.com/jainprakhar845/tomato/internal/tracking"
	"github.com/jainprakhar845/tomato/internal/types"
)

type fakeRebuildRedis struct {
	added       []string
	removed     []string
	deleted     []string
	scannedSets []platformredis.RiderOrderMembers
	scannedGeos []string
	addErr      error
	remErr      error
	delErr      error
	scanSetErr  error
	scanGeoErr  error
}

func (f *fakeRebuildRedis) AddRiderOrder(_ context.Context, riderID, orderID string, _ tracking.OrderGeo) error {
	if f.addErr != nil {
		return f.addErr
	}
	f.added = append(f.added, riderID+":"+orderID)
	return nil
}

func (f *fakeRebuildRedis) RemoveRiderOrder(_ context.Context, riderID, orderID string) error {
	if f.remErr != nil {
		return f.remErr
	}
	f.removed = append(f.removed, riderID+":"+orderID)
	return nil
}

func (f *fakeRebuildRedis) DeleteOrderGeo(_ context.Context, orderID string) error {
	if f.delErr != nil {
		return f.delErr
	}
	f.deleted = append(f.deleted, orderID)
	return nil
}

func (f *fakeRebuildRedis) ScanOrdersOfRiders(_ context.Context, _ int64) ([]platformredis.RiderOrderMembers, error) {
	return f.scannedSets, f.scanSetErr
}

func (f *fakeRebuildRedis) ScanOrderGeoIDs(_ context.Context, _ int64) ([]string, error) {
	return f.scannedGeos, f.scanGeoErr
}

type fakeRebuildStore struct {
	active           []ActiveChannelEntry
	ownedRiders      map[string]struct{}
	ownedOrders      map[string]struct{}
	freshRiderActive map[string]map[string]struct{}
	freshOrderActive map[string]struct{}
	actErr           error
	ownedRidersErr   error
	ownedOrdersErr   error
	freshRiderErr    error
	freshOrderActErr error
}

func (s *fakeRebuildStore) ListActiveChannels(_ context.Context) ([]ActiveChannelEntry, error) {
	return s.active, s.actErr
}

func (s *fakeRebuildStore) FilterOwnedRiderIDs(_ context.Context, _ []string) (map[string]struct{}, error) {
	return s.ownedRiders, s.ownedRidersErr
}

func (s *fakeRebuildStore) FilterOwnedOrderIDs(_ context.Context, _ []string) (map[string]struct{}, error) {
	return s.ownedOrders, s.ownedOrdersErr
}

func (s *fakeRebuildStore) ListActiveAssignmentsForRiders(_ context.Context, _ []string) (map[string]map[string]struct{}, error) {
	return s.freshRiderActive, s.freshRiderErr
}

func (s *fakeRebuildStore) FilterOrdersWithActiveAssignment(_ context.Context, _ []string) (map[string]struct{}, error) {
	return s.freshOrderActive, s.freshOrderActErr
}

func TestChannelRebuildSweeper_Integration(t *testing.T) {
	env := newOfferTestEnv(t)
	pool := env.pool
	rdb := testutil.Redis(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	city := env.seedCity(t, "rebuild-city")
	rider1 := env.seedRider(t, city.cityID, 2, true)
	rider2 := env.seedRider(t, city.cityID, 2, true)

	// Order 1: ACTIVE with rider1 (READY) -> must be rebuilt.
	order1 := env.seedOrder(t, city, "rebuild-o1", types.StatusReady)
	var assign1 string
	if err := pool.QueryRow(ctx, `
INSERT INTO assignments (order_id, rider_id, fencing_token, status, lease_expires_at)
VALUES ($1, $2, 1, 'ACTIVE', now() + interval '15 minutes')
RETURNING id`, order1, rider1).Scan(&assign1); err != nil {
		t.Fatalf("insert assign1: %v", err)
	}
	if _, err := pool.Exec(ctx, `UPDATE orders SET active_assignment_id = $1, fencing_token = 1 WHERE id = $2`, assign1, order1); err != nil {
		t.Fatalf("update order1: %v", err)
	}

	// Order 2: rider1 REVOKED 2 hours ago (well past any 10-minute window),
	// rider2 ACTIVE now (PICKED_UP). Sweep must prune order2 from rider1 while
	// rebuilding rider2 and keeping ordergeo:order2 with PICKED_UP.
	order2 := env.seedOrder(t, city, "rebuild-o2", types.StatusPickedUp)
	if _, err := pool.Exec(ctx, `
INSERT INTO assignments (order_id, rider_id, fencing_token, status, lease_expires_at, ended_at)
VALUES ($1, $2, 1, 'REVOKED', now() + interval '15 minutes', now() - interval '2 hours')`, order2, rider1); err != nil {
		t.Fatalf("insert revoked assign for order2: %v", err)
	}
	var assign2 string
	if err := pool.QueryRow(ctx, `
INSERT INTO assignments (order_id, rider_id, fencing_token, status, lease_expires_at)
VALUES ($1, $2, 2, 'ACTIVE', now() + interval '15 minutes')
RETURNING id`, order2, rider2).Scan(&assign2); err != nil {
		t.Fatalf("insert assign2: %v", err)
	}
	if _, err := pool.Exec(ctx, `UPDATE orders SET active_assignment_id = $1, fencing_token = 2 WHERE id = $2`, assign2, order2); err != nil {
		t.Fatalf("update order2: %v", err)
	}

	// Order 3: DELIVERED with COMPLETED assignment ended 2 hours ago -> must
	// still be pruned from both orders_of and ordergeo.
	order3 := env.seedOrder(t, city, "rebuild-o3", types.StatusDelivered)
	if _, err := pool.Exec(ctx, `
INSERT INTO assignments (order_id, rider_id, fencing_token, status, lease_expires_at, ended_at)
VALUES ($1, $2, 1, 'COMPLETED', now() + interval '15 minutes', now() - interval '2 hours')`, order3, rider1); err != nil {
		t.Fatalf("insert assign3: %v", err)
	}

	// Simulate keys from another DB schema sharing Redis plus a non-UUID key.
	const (
		foreignRiderID = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
		foreignOrderID = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"
		nonUUIDRiderID = "not-a-uuid-rider"
	)

	t.Cleanup(func() {
		cleanCtx, cleanCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cleanCancel()
		_ = rdb.Del(cleanCtx,
			platformredis.OrdersOfRiderKey(rider1),
			platformredis.OrdersOfRiderKey(rider2),
			platformredis.OrdersOfRiderKey(foreignRiderID),
			platformredis.OrdersOfRiderKey(nonUUIDRiderID),
			platformredis.OrderGeoKey(order1),
			platformredis.OrderGeoKey(order2),
			platformredis.OrderGeoKey(order3),
			platformredis.OrderGeoKey(foreignOrderID),
		).Err()
	})

	// Seed stale entries on rider1 and order3, foreign schema keys, and non-UUID key.
	if err := rdb.SAdd(ctx, platformredis.OrdersOfRiderKey(rider1), order2, order3).Err(); err != nil {
		t.Fatalf("seed stale orders_of: %v", err)
	}
	if err := rdb.HSet(ctx, platformredis.OrderGeoKey(order3), "rest_lat", "12.97", "rest_lng", "77.59", "dest_lat", "12.97", "dest_lng", "77.60", "status", "PICKED_UP").Err(); err != nil {
		t.Fatalf("seed stale ordergeo3: %v", err)
	}
	if err := rdb.SAdd(ctx, platformredis.OrdersOfRiderKey(foreignRiderID), foreignOrderID).Err(); err != nil {
		t.Fatalf("seed foreign orders_of: %v", err)
	}
	if err := rdb.HSet(ctx, platformredis.OrderGeoKey(foreignOrderID), "rest_lat", "12.97", "rest_lng", "77.59", "dest_lat", "12.97", "dest_lng", "77.60", "status", "READY").Err(); err != nil {
		t.Fatalf("seed foreign ordergeo: %v", err)
	}
	if err := rdb.SAdd(ctx, platformredis.OrdersOfRiderKey(nonUUIDRiderID), order3).Err(); err != nil {
		t.Fatalf("seed non-UUID orders_of: %v", err)
	}

	store := platformredis.NewTrackingStore(rdb).WithOrderGeoTTL(300 * time.Second)
	sweeper := NewChannelRebuildSweeper(pool, store)
	rebuilt, err := sweeper.SweepOnce(ctx)
	if err != nil {
		t.Fatalf("SweepOnce: %v", err)
	}
	if rebuilt != 2 {
		t.Fatalf("rebuilt = %d, want 2", rebuilt)
	}

	// rider1 should contain ONLY order1 (2h-old stale order2 and order3 pruned).
	r1Orders, err := rdb.SMembers(ctx, platformredis.OrdersOfRiderKey(rider1)).Result()
	if err != nil {
		t.Fatalf("SMembers rider1: %v", err)
	}
	if len(r1Orders) != 1 || r1Orders[0] != order1 {
		t.Fatalf("rider1 orders_of = %v, want [%s]", r1Orders, order1)
	}
	// rider2 should contain ONLY order2.
	r2Orders, err := rdb.SMembers(ctx, platformredis.OrdersOfRiderKey(rider2)).Result()
	if err != nil {
		t.Fatalf("SMembers rider2: %v", err)
	}
	if len(r2Orders) != 1 || r2Orders[0] != order2 {
		t.Fatalf("rider2 orders_of = %v, want [%s]", r2Orders, order2)
	}

	// ordergeo1 & ordergeo2 rebuilt with TTL; 2h-old ordergeo3 deleted.
	geo1, found, err := store.GetOrderGeo(ctx, order1)
	if err != nil || !found || geo1.Status != "READY" {
		t.Fatalf("ordergeo1 = (%#v, %v, %v), want READY", geo1, found, err)
	}
	ttl1, _ := rdb.TTL(ctx, platformredis.OrderGeoKey(order1)).Result()
	if ttl1 <= 250*time.Second || ttl1 > 300*time.Second {
		t.Fatalf("ordergeo1 TTL = %v, want (250s, 300s]", ttl1)
	}
	geo2, found, err := store.GetOrderGeo(ctx, order2)
	if err != nil || !found || geo2.Status != "PICKED_UP" {
		t.Fatalf("ordergeo2 = (%#v, %v, %v), want PICKED_UP", geo2, found, err)
	}
	if _, found, err := store.GetOrderGeo(ctx, order3); err != nil || found {
		t.Fatalf("ordergeo3 should be deleted, got found=%v err=%v", found, err)
	}

	// Foreign schema keys must remain untouched.
	foreignMembers, err := rdb.SMembers(ctx, platformredis.OrdersOfRiderKey(foreignRiderID)).Result()
	if err != nil || len(foreignMembers) != 1 || foreignMembers[0] != foreignOrderID {
		t.Fatalf("foreign orders_of = (%v, %v), want [%s]", foreignMembers, err, foreignOrderID)
	}
	if _, found, err := store.GetOrderGeo(ctx, foreignOrderID); err != nil || !found {
		t.Fatalf("foreign ordergeo should remain untouched: found=%v err=%v", found, err)
	}
}

func TestChannelRebuildSweeper_PreservesNewlyActiveAndJoinsErrors(t *testing.T) {
	var nilSweeper *ChannelRebuildSweeper
	if _, err := nilSweeper.SweepOnce(context.Background()); err == nil {
		t.Fatal("expected error for nil sweeper")
	}

	const (
		r1 = "11111111-1111-4111-8111-111111111111"
		o1 = "22222222-2222-4222-8222-222222222222"
		o2 = "33333333-3333-4333-8333-333333333333"
		o3 = "44444444-4444-4444-8444-444444444444"
	)

	// Guard: if an assignment becomes ACTIVE between ListActiveChannels and
	// pruning, the re-check must preserve both orders_of and ordergeo.
	guardStore := &fakeRebuildStore{
		ownedRiders:      map[string]struct{}{r1: {}},
		ownedOrders:      map[string]struct{}{o2: {}, o3: {}},
		freshRiderActive: map[string]map[string]struct{}{r1: {o2: {}}},
		freshOrderActive: map[string]struct{}{o2: {}},
	}
	guardRedis := &fakeRebuildRedis{
		scannedSets: []platformredis.RiderOrderMembers{{RiderID: r1, OrderIDs: []string{o2, o3}}},
		scannedGeos: []string{o2, o3},
	}
	if _, err := newChannelRebuildSweeperWithDeps(guardStore, guardRedis).SweepOnce(context.Background()); err != nil {
		t.Fatalf("guard SweepOnce: %v", err)
	}
	if len(guardRedis.removed) != 1 || guardRedis.removed[0] != r1+":"+o3 {
		t.Fatalf("removed = %v, want only [%s:%s] (o2 became active)", guardRedis.removed, r1, o3)
	}
	if len(guardRedis.deleted) != 1 || guardRedis.deleted[0] != o3 {
		t.Fatalf("deleted = %v, want only [%s] (o2 became active)", guardRedis.deleted, o3)
	}

	// Error joining across add, remove, and delete.
	addErr := errors.New("add failed")
	remErr := errors.New("rem failed")
	delErr := errors.New("del failed")
	errStore := &fakeRebuildStore{
		active:      []ActiveChannelEntry{{OrderID: o1, RiderID: r1}},
		ownedRiders: map[string]struct{}{r1: {}},
		ownedOrders: map[string]struct{}{o3: {}},
	}
	errRedis := &fakeRebuildRedis{
		scannedSets: []platformredis.RiderOrderMembers{{RiderID: r1, OrderIDs: []string{o3}}},
		scannedGeos: []string{o3},
		addErr:      addErr,
		remErr:      remErr,
		delErr:      delErr,
	}
	rebuilt, err := newChannelRebuildSweeperWithDeps(errStore, errRedis).SweepOnce(context.Background())
	if rebuilt != 0 {
		t.Fatalf("rebuilt = %d, want 0", rebuilt)
	}
	if !errors.Is(err, addErr) || !errors.Is(err, remErr) || !errors.Is(err, delErr) {
		t.Fatalf("expected joined add/rem/del errors, got %v", err)
	}
	if !strings.Contains(err.Error(), "order "+o3) {
		t.Fatalf("expected delete error context for %s, got %v", o3, err)
	}
}
