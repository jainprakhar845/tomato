package redis_test

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"testing"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"github.com/jainprakhar845/tomato/internal/platform/redis"
	"github.com/jainprakhar845/tomato/internal/testutil"
)

// pingTestKeys returns a unique city and rider id and removes every key a ping
// can write for them when the test ends.
func pingTestKeys(t *testing.T, client *goredis.Client) (cityID, riderID string) {
	t.Helper()
	suffix := fmt.Sprintf("%d", time.Now().UnixNano())
	cityID, riderID = "location-city-"+suffix, "location-rider-"+suffix
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = client.Del(ctx, redis.GeoRidersKey(cityID), redis.PingKey(riderID), redis.PosKey(riderID)).Err()
	})
	return cityID, riderID
}

func TestRiderLocationStore_RecordPing(t *testing.T) {
	client := testutil.Redis(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	cityID, riderID := pingTestKeys(t, client)
	geoKey := redis.GeoRidersKey(cityID)
	posKey := redis.PosKey(riderID)

	store := redis.NewRiderLocationStore(client)
	receivedAt := time.Date(2026, 12, 26, 12, 34, 56, 789000000, time.UTC)
	wasOffline, err := store.RecordPing(ctx, cityID, riderID, 12.9716, 77.5946, receivedAt)
	if err != nil {
		t.Fatalf("RecordPing first ping: %v", err)
	}
	if !wasOffline {
		t.Fatal("first ping wasOffline = false, want true")
	}

	results, err := client.GeoRadius(ctx, geoKey, 77.5946, 12.9716, &goredis.GeoRadiusQuery{
		Radius: 0.1,
		Unit:   "km",
	}).Result()
	if err != nil {
		t.Fatalf("GeoRadius: %v", err)
	}
	if len(results) != 1 || results[0].Name != riderID {
		t.Fatalf("GeoRadius results = %#v, want rider %s", results, riderID)
	}
	position, err := client.HGetAll(ctx, posKey).Result()
	if err != nil {
		t.Fatalf("HGetAll pos: %v", err)
	}
	if position["lat"] != "12.9716" || position["lng"] != "77.5946" || position["ts"] != fmt.Sprint(receivedAt.UnixMilli()) {
		t.Fatalf("position = %#v, want coordinates and received timestamp", position)
	}
	ttl, err := client.PTTL(ctx, redis.PingKey(riderID)).Result()
	if err != nil {
		t.Fatalf("PTTL ping: %v", err)
	}
	if ttl <= 59*time.Second || ttl > 60*time.Second {
		t.Fatalf("ping TTL = %v, want (59s, 60s]", ttl)
	}

	wasOffline, err = store.RecordPing(ctx, cityID, riderID, 12.972, 77.595, receivedAt.Add(5*time.Second))
	if err != nil {
		t.Fatalf("RecordPing subsequent ping: %v", err)
	}
	if wasOffline {
		t.Fatal("subsequent ping wasOffline = true, want false")
	}
	position, err = client.HGetAll(ctx, posKey).Result()
	if err != nil {
		t.Fatalf("HGetAll updated pos: %v", err)
	}
	if position["lat"] != "12.972" || position["lng"] != "77.595" || position["ts"] != fmt.Sprint(receivedAt.Add(5*time.Second).UnixMilli()) {
		t.Fatalf("updated position = %#v, want latest coordinates and timestamp", position)
	}
}

// The presence key lives for RIDER_OFFLINE_SECONDS; a non-positive value
// keeps the configured TTL.
func TestRiderLocationStore_RecordPing_UsesConfiguredTTL(t *testing.T) {
	client := testutil.Redis(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	cityID, riderID := pingTestKeys(t, client)
	store := redis.NewRiderLocationStore(client).WithPingTTL(2 * time.Second).WithPingTTL(0)

	if _, err := store.RecordPing(ctx, cityID, riderID, 12.97, 77.59, time.Now()); err != nil {
		t.Fatalf("RecordPing: %v", err)
	}
	ttl, err := client.PTTL(ctx, redis.PingKey(riderID)).Result()
	if err != nil {
		t.Fatalf("PTTL ping: %v", err)
	}
	if ttl <= time.Second || ttl > 2*time.Second {
		t.Fatalf("ping TTL = %v, want (1s, 2s]", ttl)
	}
}

// The API accepts latitudes up to ±90 but a Redis GEO set indexes only up to
// ±85.05112878: the GEO entry is clamped and pos: keeps the exact value.
func TestRiderLocationStore_RecordPing_ClampsLatitudeForGeoOnly(t *testing.T) {
	client := testutil.Redis(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	cityID, riderID := pingTestKeys(t, client)
	if _, err := redis.NewRiderLocationStore(client).RecordPing(ctx, cityID, riderID, -90, -180, time.Now()); err != nil {
		t.Fatalf("RecordPing at the south-west corner: %v", err)
	}
	if err := client.ZScore(ctx, redis.GeoRidersKey(cityID), riderID).Err(); err != nil {
		t.Fatalf("rider missing from GEO set after a boundary ping: %v", err)
	}
	position, err := client.HGetAll(ctx, redis.PosKey(riderID)).Result()
	if err != nil {
		t.Fatalf("HGetAll pos: %v", err)
	}
	if position["lat"] != "-90" || position["lng"] != "-180" {
		t.Fatalf("position = %#v, want the exact (-90, -180)", position)
	}
}

func TestRiderLocationStore_RecordPing_RejectsInvalidInput(t *testing.T) {
	client := testutil.Redis(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	cityID, riderID := pingTestKeys(t, client)
	store := redis.NewRiderLocationStore(client)
	now := time.Now()

	cases := []struct {
		name            string
		cityID, riderID string
		lat, lng        float64
	}{
		{name: "empty city", cityID: "", riderID: riderID, lat: 12, lng: 77},
		{name: "blank city", cityID: "  ", riderID: riderID, lat: 12, lng: 77},
		{name: "empty rider", cityID: cityID, riderID: "", lat: 12, lng: 77},
		{name: "latitude too high", cityID: cityID, riderID: riderID, lat: 90.1, lng: 77},
		{name: "latitude NaN", cityID: cityID, riderID: riderID, lat: math.NaN(), lng: 77},
		{name: "longitude too low", cityID: cityID, riderID: riderID, lat: 12, lng: -180.1},
		{name: "longitude infinite", cityID: cityID, riderID: riderID, lat: 12, lng: math.Inf(1)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := store.RecordPing(ctx, tc.cityID, tc.riderID, tc.lat, tc.lng, now); err == nil {
				t.Fatal("RecordPing error = nil, want a validation error")
			}
		})
	}
	if exists := client.Exists(ctx, redis.PingKey(riderID)).Val(); exists != 0 {
		t.Fatalf("ping key exists after rejected pings, count=%d", exists)
	}
	if members := client.ZCard(ctx, redis.GeoRidersKey(cityID)).Val(); members != 0 {
		t.Fatalf("GEO set has %d members after rejected pings, want 0", members)
	}
}

// The transaction's returned error covers only its first command, so a failure
// in a later command must be reported from that command's own result.
func TestRiderLocationStore_RecordPing_ReportsEveryCommandError(t *testing.T) {
	client := testutil.Redis(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	cityID, riderID := pingTestKeys(t, client)
	// pos: is a string, so GEOADD succeeds and the HSET inside the same
	// transaction fails.
	if err := client.Set(ctx, redis.PosKey(riderID), "not-a-hash", 0).Err(); err != nil {
		t.Fatalf("seed wrong-type pos key: %v", err)
	}

	_, err := redis.NewRiderLocationStore(client).RecordPing(ctx, cityID, riderID, 12.97, 77.59, time.Now())
	if err == nil {
		t.Fatal("RecordPing error = nil, want the HSET failure")
	}
	if errors.Is(err, goredis.Nil) {
		t.Fatalf("RecordPing error = %v, want a command error rather than a missing key", err)
	}
	if !strings.Contains(err.Error(), "position") {
		t.Fatalf("RecordPing error = %v, want the position write to be reported", err)
	}
}

func TestRiderLocationStore_ClearPingKeepsPosition(t *testing.T) {
	client := testutil.Redis(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	cityID, riderID := pingTestKeys(t, client)
	store := redis.NewRiderLocationStore(client)
	if _, err := store.RecordPing(ctx, cityID, riderID, 12.97, 77.59, time.Now()); err != nil {
		t.Fatalf("RecordPing: %v", err)
	}
	if err := store.ClearPing(ctx, riderID); err != nil {
		t.Fatalf("ClearPing: %v", err)
	}
	if exists := client.Exists(ctx, redis.PingKey(riderID)).Val(); exists != 0 {
		t.Fatalf("ping key exists after ClearPing, count=%d", exists)
	}
	if exists := client.Exists(ctx, redis.PosKey(riderID)).Val(); exists != 1 {
		t.Fatalf("position key exists after ClearPing = %d, want 1", exists)
	}
	if err := client.ZScore(ctx, redis.GeoRidersKey(cityID), riderID).Err(); err != nil {
		t.Fatalf("rider missing from GEO set after ClearPing: %v", err)
	}

	var nilStore *redis.RiderLocationStore
	if err := nilStore.ClearPing(ctx, "rider"); err == nil {
		t.Fatal("nil store ClearPing error = nil, want error")
	}
	if err := store.ClearPing(ctx, "  "); err == nil {
		t.Fatal("ClearPing with blank rider id error = nil, want error")
	}
	unreachable := redis.NewClient("127.0.0.1:1")
	defer unreachable.Close()
	if err := redis.NewRiderLocationStore(unreachable).ClearPing(ctx, "rider"); err == nil {
		t.Fatal("ClearPing against unreachable Redis error = nil, want error")
	}
}

func TestRiderLocationStore_UndoPingRemovesEverything(t *testing.T) {
	client := testutil.Redis(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	cityID, riderID := pingTestKeys(t, client)
	store := redis.NewRiderLocationStore(client)
	if _, err := store.RecordPing(ctx, cityID, riderID, 12.97, 77.59, time.Now()); err != nil {
		t.Fatalf("RecordPing: %v", err)
	}
	if err := store.UndoPing(ctx, cityID, riderID); err != nil {
		t.Fatalf("UndoPing: %v", err)
	}
	if exists := client.Exists(ctx, redis.PingKey(riderID), redis.PosKey(riderID)).Val(); exists != 0 {
		t.Fatalf("ping/pos keys exist after UndoPing, count=%d", exists)
	}
	if members := client.ZCard(ctx, redis.GeoRidersKey(cityID)).Val(); members != 0 {
		t.Fatalf("GEO set has %d members after UndoPing, want 0", members)
	}

	if err := store.UndoPing(ctx, "", riderID); err == nil {
		t.Fatal("UndoPing with empty city id error = nil, want error")
	}
	var nilStore *redis.RiderLocationStore
	if err := nilStore.UndoPing(ctx, cityID, riderID); err == nil {
		t.Fatal("nil store UndoPing error = nil, want error")
	}
}

func TestRiderLocationStore_RecordPing_Failures(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	now := time.Now()

	var nilStore *redis.RiderLocationStore
	if _, err := nilStore.RecordPing(ctx, "city", "rider", 12, 77, now); err == nil {
		t.Fatal("nil store RecordPing error = nil, want error")
	}

	client := redis.NewClient("127.0.0.1:1")
	defer client.Close()
	if _, err := redis.NewRiderLocationStore(client).RecordPing(ctx, "city", "rider", 12, 77, now); err == nil {
		t.Fatal("unreachable Redis RecordPing error = nil, want error")
	} else if errors.Is(err, goredis.Nil) {
		t.Fatalf("unreachable Redis RecordPing error = %v, want connection error", err)
	}
}

func TestRiderLocationStore_FindMissingPingsAndRemoveFromGeo(t *testing.T) {
	client := testutil.Redis(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	suffix := fmt.Sprintf("%d", time.Now().UnixNano())
	cityA := "missing-city-a-" + suffix
	cityB := "missing-city-b-" + suffix
	riders := make([]string, 5)
	for i := range riders {
		riders[i] = fmt.Sprintf("missing-rider-%s-%d", suffix, i)
	}
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		keys := []string{redis.GeoRidersKey(cityA), redis.GeoRidersKey(cityB)}
		for _, id := range riders {
			keys = append(keys, redis.PingKey(id), redis.PosKey(id))
		}
		_ = client.Del(cleanupCtx, keys...).Err()
	})

	store := redis.NewRiderLocationStore(client).WithPingTTL(30 * time.Second)

	// Empty input is a no-op.
	missing, err := store.FindMissingPings(ctx, nil, 2)
	if err != nil {
		t.Fatalf("FindMissingPings(nil): %v", err)
	}
	if len(missing) != 0 {
		t.Fatalf("FindMissingPings(nil) = %v, want empty", missing)
	}

	// Riders 0, 2, 4 have live pings; riders 1, 3 are missing.
	now := time.Now().UTC()
	for _, idx := range []int{0, 2, 4} {
		if _, err := store.RecordPing(ctx, cityA, riders[idx], 12.97, 77.59, now); err != nil {
			t.Fatalf("RecordPing rider %d: %v", idx, err)
		}
	}
	// Put rider 2 in cityB as well to verify RemoveFromGeo is city-scoped.
	if _, err := store.RecordPing(ctx, cityB, riders[2], 12.97, 77.59, now); err != nil {
		t.Fatalf("RecordPing cityB rider 2: %v", err)
	}

	// Use batchSize=2 to span 3 pipeline batches.
	missing, err = store.FindMissingPings(ctx, riders, 2)
	if err != nil {
		t.Fatalf("FindMissingPings: %v", err)
	}
	want := []string{riders[1], riders[3]}
	if len(missing) != len(want) || missing[0] != want[0] || missing[1] != want[1] {
		t.Fatalf("FindMissingPings = %v, want %v", missing, want)
	}

	// RemoveFromGeo removes only rider 2 from cityA and preserves pos: and cityB.
	if err := store.RemoveFromGeo(ctx, cityA, riders[2]); err != nil {
		t.Fatalf("RemoveFromGeo: %v", err)
	}
	if err := client.ZScore(ctx, redis.GeoRidersKey(cityA), riders[2]).Err(); !errors.Is(err, goredis.Nil) {
		t.Fatalf("rider 2 still in cityA GEO set: err=%v", err)
	}
	if err := client.ZScore(ctx, redis.GeoRidersKey(cityA), riders[0]).Err(); err != nil {
		t.Fatalf("rider 0 unexpectedly removed from cityA GEO set: %v", err)
	}
	if err := client.ZScore(ctx, redis.GeoRidersKey(cityB), riders[2]).Err(); err != nil {
		t.Fatalf("rider 2 unexpectedly removed from cityB GEO set: %v", err)
	}
	if exists := client.Exists(ctx, redis.PosKey(riders[2])).Val(); exists != 1 {
		t.Fatalf("pos key count after RemoveFromGeo = %d, want 1", exists)
	}

	// Failure cases.
	var nilStore *redis.RiderLocationStore
	if _, err := nilStore.FindMissingPings(ctx, riders, 2); err == nil {
		t.Fatal("nil store FindMissingPings error = nil, want error")
	}
	if err := nilStore.RemoveFromGeo(ctx, cityA, riders[0]); err == nil {
		t.Fatal("nil store RemoveFromGeo error = nil, want error")
	}
	if _, err := store.FindMissingPings(ctx, []string{"  "}, 2); err == nil {
		t.Fatal("FindMissingPings blank rider error = nil, want error")
	}
	if err := store.RemoveFromGeo(ctx, "", riders[0]); err == nil {
		t.Fatal("RemoveFromGeo empty city error = nil, want error")
	}
	if err := store.RemoveFromGeo(ctx, cityA, ""); err == nil {
		t.Fatal("RemoveFromGeo empty rider error = nil, want error")
	}

	unreachable := redis.NewClient("127.0.0.1:1")
	defer unreachable.Close()
	if _, err := redis.NewRiderLocationStore(unreachable).FindMissingPings(ctx, riders, 2); err == nil {
		t.Fatal("unreachable Redis FindMissingPings error = nil, want error")
	}
	if err := redis.NewRiderLocationStore(unreachable).RemoveFromGeo(ctx, cityA, riders[0]); err == nil {
		t.Fatal("unreachable Redis RemoveFromGeo error = nil, want error")
	}
}
