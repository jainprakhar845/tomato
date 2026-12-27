package redis_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"github.com/jainprakhar845/tomato/internal/platform/redis"
	"github.com/jainprakhar845/tomato/internal/testutil"
)

func isolatedStreamAndGroup(t *testing.T) (string, string) {
	t.Helper()
	suffix := fmt.Sprintf("%d", time.Now().UnixNano())
	return "dispatch:test:" + suffix, "workers:test:" + suffix
}

func TestDispatchConsumer_GroupReadAckAndNoGroup(t *testing.T) {
	client := testutil.Redis(t)
	ctx := context.Background()
	stream, group := isolatedStreamAndGroup(t)
	t.Cleanup(func() { _ = client.Del(context.Background(), stream).Err() })

	// Enqueue before group creation to confirm group starts at ID "0".
	if err := client.XAdd(ctx, &goredis.XAddArgs{
		Stream: stream,
		Values: map[string]any{"order_id": "11111111-1111-4111-8111-111111111111", "city_id": "22222222-2222-4222-8222-222222222222"},
	}).Err(); err != nil {
		t.Fatalf("xadd pre-group: %v", err)
	}

	c := redis.NewDispatchConsumer(client)
	if err := c.EnsureGroup(ctx, stream, group); err != nil {
		t.Fatalf("EnsureGroup first: %v", err)
	}
	// Repeating EnsureGroup must ignore BUSYGROUP.
	if err := c.EnsureGroup(ctx, stream, group); err != nil {
		t.Fatalf("EnsureGroup second (BUSYGROUP): %v", err)
	}

	jobs, err := c.ReadJobs(ctx, stream, group, "c-0", 1, 50*time.Millisecond)
	if err != nil {
		t.Fatalf("ReadJobs: %v", err)
	}
	if len(jobs) != 1 || jobs[0].OrderID != "11111111-1111-4111-8111-111111111111" || jobs[0].CityID != "22222222-2222-4222-8222-222222222222" {
		t.Fatalf("jobs = %#v, want 1 pre-group job", jobs)
	}

	// Block timeout returns nil, nil.
	empty, err := c.ReadJobs(ctx, stream, group, "c-0", 1, 30*time.Millisecond)
	if err != nil || len(empty) != 0 {
		t.Fatalf("timeout ReadJobs = (%#v, %v), want (nil, nil)", empty, err)
	}

	// Ack clears the PEL entry.
	if err := c.Ack(ctx, stream, group, jobs[0].MessageID); err != nil {
		t.Fatalf("Ack: %v", err)
	}
	pending, err := client.XPending(ctx, stream, group).Result()
	if err != nil {
		t.Fatalf("XPending: %v", err)
	}
	if pending.Count != 0 {
		t.Fatalf("pending count = %d, want 0", pending.Count)
	}

	// XGROUP DESTROY causes ReadJobs to wrap ErrNoGroup.
	if err := client.XGroupDestroy(ctx, stream, group).Err(); err != nil {
		t.Fatalf("XGroupDestroy: %v", err)
	}
	if _, err := c.ReadJobs(ctx, stream, group, "c-0", 1, 30*time.Millisecond); !errors.Is(err, redis.ErrNoGroup) {
		t.Fatalf("ReadJobs after destroy err = %v, want ErrNoGroup", err)
	}
}

func TestDispatchConsumer_SearchNearbyAndFilterFresh(t *testing.T) {
	client := testutil.Redis(t)
	ctx := context.Background()
	cityID := fmt.Sprintf("city-search-%d", time.Now().UnixNano())
	rNear := fmt.Sprintf("r-near-%d", time.Now().UnixNano())
	rMid := fmt.Sprintf("r-mid-%d", time.Now().UnixNano())
	rFar := fmt.Sprintf("r-far-%d", time.Now().UnixNano())
	rOut := fmt.Sprintf("r-out-%d", time.Now().UnixNano())
	t.Cleanup(func() {
		_ = client.Del(context.Background(), redis.GeoRidersKey(cityID), redis.PingKey(rNear), redis.PingKey(rMid), redis.PingKey(rFar), redis.PingKey(rOut)).Err()
	})

	loc := redis.NewRiderLocationStore(client).WithPingTTL(30 * time.Second)
	now := time.Now().UTC()
	// Restaurant at (12.9716, 77.5946).
	if _, err := loc.RecordPing(ctx, cityID, rNear, 12.9720, 77.5946, now); err != nil { // ~0.04 km
		t.Fatalf("ping rNear: %v", err)
	}
	if _, err := loc.RecordPing(ctx, cityID, rMid, 12.9900, 77.5946, now); err != nil { // ~2.0 km
		t.Fatalf("ping rMid: %v", err)
	}
	if _, err := loc.RecordPing(ctx, cityID, rFar, 13.0350, 77.5946, now); err != nil { // ~7.0 km
		t.Fatalf("ping rFar: %v", err)
	}
	if _, err := loc.RecordPing(ctx, cityID, rOut, 13.1000, 77.5946, now); err != nil { // ~14.3 km
		t.Fatalf("ping rOut: %v", err)
	}

	c := redis.NewDispatchConsumer(client)
	within5, err := c.SearchNearbyRiders(ctx, cityID, 12.9716, 77.5946, 5)
	if err != nil {
		t.Fatalf("SearchNearby 5km: %v", err)
	}
	if len(within5) != 2 || within5[0] != rNear || within5[1] != rMid {
		t.Fatalf("within5 = %#v, want [%s %s]", within5, rNear, rMid)
	}

	within10, err := c.SearchNearbyRiders(ctx, cityID, 12.9716, 77.5946, 10)
	if err != nil {
		t.Fatalf("SearchNearby 10km: %v", err)
	}
	if len(within10) != 3 || within10[0] != rNear || within10[1] != rMid || within10[2] != rFar {
		t.Fatalf("within10 = %#v, want [%s %s %s]", within10, rNear, rMid, rFar)
	}

	// Remove middle rider's ping key; order of remaining entries stays intact.
	if err := client.Del(ctx, redis.PingKey(rMid)).Err(); err != nil {
		t.Fatalf("del ping rMid: %v", err)
	}
	fresh, err := c.FilterFreshRiders(ctx, within10)
	if err != nil {
		t.Fatalf("FilterFreshRiders: %v", err)
	}
	if len(fresh) != 2 || fresh[0] != rNear || fresh[1] != rFar {
		t.Fatalf("fresh = %#v, want [%s %s]", fresh, rNear, rFar)
	}

	// Empty list is a no-op.
	if empty, err := c.FilterFreshRiders(ctx, nil); err != nil || len(empty) != 0 {
		t.Fatalf("empty FilterFreshRiders = (%#v, %v), want (nil, nil)", empty, err)
	}
}

func TestDispatchConsumer_PolarLatitudeClampedAndRejectsBadRadius(t *testing.T) {
	client := testutil.Redis(t)
	ctx := context.Background()
	cityID := fmt.Sprintf("city-polar-%d", time.Now().UnixNano())
	riderID := fmt.Sprintf("r-polar-%d", time.Now().UnixNano())
	t.Cleanup(func() {
		_ = client.Del(context.Background(), redis.GeoRidersKey(cityID), redis.PingKey(riderID)).Err()
	})

	loc := redis.NewRiderLocationStore(client).WithPingTTL(30 * time.Second)
	if _, err := loc.RecordPing(ctx, cityID, riderID, 89.0, 10.0, time.Now().UTC()); err != nil {
		t.Fatalf("ping polar rider: %v", err)
	}

	c := redis.NewDispatchConsumer(client)
	found, err := c.SearchNearbyRiders(ctx, cityID, 89.5, 10.0, 5)
	if err != nil {
		t.Fatalf("SearchNearby polar: %v", err)
	}
	if len(found) != 1 || found[0] != riderID {
		t.Fatalf("found polar riders = %#v, want [%s]", found, riderID)
	}
	if _, err := c.SearchNearbyRiders(ctx, cityID, 12, 77, 0); err == nil {
		t.Fatalf("expected error for zero radius")
	}
	if _, err := c.SearchNearbyRiders(ctx, cityID, 91, 77, 5); err == nil {
		t.Fatalf("expected error for invalid latitude")
	}
}
