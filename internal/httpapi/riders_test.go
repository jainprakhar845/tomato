package httpapi

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/jainprakhar845/tomato/internal/auth"
	"github.com/jainprakhar845/tomato/internal/platform/clock"
	platformredis "github.com/jainprakhar845/tomato/internal/platform/redis"
	"github.com/jainprakhar845/tomato/internal/riders"
)

func postRiderLocation(router http.Handler, token, riderID, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, "/api/riders/"+riderID+"/location", bytes.NewBufferString(body))
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	return rec
}

// registerRiderRoutes mounts the location route on env.router. A nil clock
// uses the system clock.
func registerRiderRoutes(env orderTestEnv, clk clock.Clock) {
	svc := riders.NewService(riders.NewStore(env.pool), platformredis.NewRiderLocationStore(env.redis))
	if clk != nil {
		svc = svc.WithClock(clk)
	}
	env.router.RegisterRiders(svc)
}

// seedLocationRider inserts an offline rider in cityID and returns its id with
// a rider token for it. The rider's Redis keys are removed when the test ends.
func seedLocationRider(t *testing.T, env orderTestEnv, cityID string) (string, string) {
	t.Helper()
	var riderID string
	if err := env.pool.QueryRow(context.Background(), `
		INSERT INTO riders (city_id, capacity, is_online) VALUES ($1, 2, false)
		RETURNING id`, cityID).Scan(&riderID); err != nil {
		t.Fatalf("seed rider: %v", err)
	}
	t.Cleanup(func() { removeRiderKeys(t, env, cityID, riderID) })
	return riderID, issueTestToken(t, env.auth, riderID, auth.RoleRider, cityID)
}

func removeRiderKeys(t *testing.T, env orderTestEnv, cityID, riderID string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = env.redis.ZRem(ctx, platformredis.GeoRidersKey(cityID), riderID).Err()
	_ = env.redis.Del(ctx, platformredis.PosKey(riderID), platformredis.PingKey(riderID)).Err()
}

// riderOnlineState reads is_online and online_epoch for riderID.
func riderOnlineState(t *testing.T, env orderTestEnv, riderID string) (bool, int64) {
	t.Helper()
	var online bool
	var epoch int64
	if err := env.pool.QueryRow(context.Background(), `SELECT is_online, online_epoch FROM riders WHERE id = $1`, riderID).Scan(&online, &epoch); err != nil {
		t.Fatalf("query rider online state: %v", err)
	}
	return online, epoch
}

// requireNoRiderKeys asserts that riderID has no presence key, no position
// hash and no entry in cityID's GEO set.
func requireNoRiderKeys(t *testing.T, env orderTestEnv, cityID, riderID string) {
	t.Helper()
	ctx := context.Background()
	if n := env.redis.Exists(ctx, platformredis.PingKey(riderID), platformredis.PosKey(riderID)).Val(); n != 0 {
		t.Fatalf("rider %s has %d ping/pos keys, want none", riderID, n)
	}
	if err := env.redis.ZScore(ctx, platformredis.GeoRidersKey(cityID), riderID).Err(); err == nil {
		t.Fatalf("rider %s is still a member of %s", riderID, platformredis.GeoRidersKey(cityID))
	}
}

// R29: an offline rider pings, then pings again. The first ping writes
// is_online = true once. The steady-state ping acquires no Postgres
// connection at all and leaves online_epoch unchanged.
func TestRiderLocation_SuccessAndSteadyPing(t *testing.T) {
	env := newOrderTestEnv(t)
	actors := env.seedCity(t, "RiderLocationSuccessCity")
	riderID, riderToken := seedLocationRider(t, env, actors.cityID)
	receivedAt := time.Date(2026, 12, 26, 12, 30, 0, 0, time.UTC)
	registerRiderRoutes(env, clock.NewFake(receivedAt))

	rec := postRiderLocation(env.router, riderToken, riderID, `{"lat":12.9716,"lng":77.5946}`)
	if rec.Code != http.StatusNoContent {
		t.Fatalf("first ping status = %d, want 204; body=%s", rec.Code, rec.Body.String())
	}
	if rec.Body.Len() != 0 {
		t.Fatalf("first ping response body = %q, want empty", rec.Body.String())
	}

	ctx := context.Background()
	online, epoch := riderOnlineState(t, env, riderID)
	if !online || epoch != 1 {
		t.Fatalf("rider online state = (%v, %d), want (true, 1)", online, epoch)
	}

	geoResults, err := env.redis.GeoRadius(ctx, platformredis.GeoRidersKey(actors.cityID), 77.5946, 12.9716, &redis.GeoRadiusQuery{
		Radius: 0.1,
		Unit:   "km",
	}).Result()
	if err != nil {
		t.Fatalf("GeoRadius rider: %v", err)
	}
	if len(geoResults) != 1 || geoResults[0].Name != riderID {
		t.Fatalf("GeoRadius results = %#v, want rider %s", geoResults, riderID)
	}
	position, err := env.redis.HGetAll(ctx, platformredis.PosKey(riderID)).Result()
	if err != nil {
		t.Fatalf("HGetAll rider position: %v", err)
	}
	if position["lat"] != "12.9716" || position["lng"] != "77.5946" || position["ts"] != fmt.Sprint(receivedAt.UnixMilli()) {
		t.Fatalf("position = %#v, want received coordinates and server timestamp", position)
	}

	acquiredBefore := env.pool.Stat().AcquireCount()
	rec = postRiderLocation(env.router, riderToken, riderID, `{"lat":12.972,"lng":77.595}`)
	if rec.Code != http.StatusNoContent {
		t.Fatalf("steady-state ping status = %d, want 204; body=%s", rec.Code, rec.Body.String())
	}
	if acquired := env.pool.Stat().AcquireCount() - acquiredBefore; acquired != 0 {
		t.Fatalf("steady-state ping acquired %d Postgres connection(s), want 0", acquired)
	}
	if online, epoch = riderOnlineState(t, env, riderID); !online || epoch != 1 {
		t.Fatalf("rider online state after steady-state ping = (%v, %d), want (true, 1)", online, epoch)
	}
}

// R29: many first pings from the same rider arriving at once produce exactly
// one online transition.
func TestRiderLocation_ConcurrentFirstPingsTransitionOnce(t *testing.T) {
	env := newOrderTestEnv(t)
	actors := env.seedCity(t, "RiderLocationConcurrentCity")
	riderID, riderToken := seedLocationRider(t, env, actors.cityID)
	registerRiderRoutes(env, nil)

	const n = 12
	codes := make([]int, n)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			codes[idx] = postRiderLocation(env.router, riderToken, riderID, `{"lat":12.97,"lng":77.59}`).Code
		}(i)
	}
	close(start)
	wg.Wait()
	for i, code := range codes {
		if code != http.StatusNoContent {
			t.Fatalf("ping %d status = %d, want 204", i, code)
		}
	}
	if online, epoch := riderOnlineState(t, env, riderID); !online || epoch != 1 {
		t.Fatalf("rider online state after %d concurrent first pings = (%v, %d), want (true, 1)", n, online, epoch)
	}
}

// A ping that finds no ping key always writes Postgres and advances
// online_epoch, whether the rider was offline (coming back online) or already
// online (Redis lost the key). Advancing the epoch for an already-online rider
// is what makes the offline sweep's compare-and-set fail when a ping lands
// inside the sweep's window (R30).
func TestRiderLocation_PingKeyMissingAdvancesOnlineEpoch(t *testing.T) {
	env := newOrderTestEnv(t)
	actors := env.seedCity(t, "RiderLocationEpochCity")
	riderID, riderToken := seedLocationRider(t, env, actors.cityID)
	registerRiderRoutes(env, nil)
	ctx := context.Background()

	mustPing := func(step string) {
		t.Helper()
		if rec := postRiderLocation(env.router, riderToken, riderID, `{"lat":12.97,"lng":77.59}`); rec.Code != http.StatusNoContent {
			t.Fatalf("%s: status = %d, want 204; body=%s", step, rec.Code, rec.Body.String())
		}
	}

	mustPing("first ping")
	if online, epoch := riderOnlineState(t, env, riderID); !online || epoch != 1 {
		t.Fatalf("after the first ping online state = (%v, %d), want (true, 1)", online, epoch)
	}

	// The sweep has marked the rider offline and the ping key has expired.
	if _, err := env.pool.Exec(ctx, `UPDATE riders SET is_online = false, online_epoch = 7 WHERE id = $1`, riderID); err != nil {
		t.Fatalf("simulate the offline sweep: %v", err)
	}
	if err := env.redis.Del(ctx, platformredis.PingKey(riderID)).Err(); err != nil {
		t.Fatalf("delete ping key: %v", err)
	}
	mustPing("ping after going offline")
	if online, epoch := riderOnlineState(t, env, riderID); !online || epoch != 8 {
		t.Fatalf("after coming back online state = (%v, %d), want (true, 8)", online, epoch)
	}

	// The rider is still online, but Redis lost the ping key.
	if err := env.redis.Del(ctx, platformredis.PingKey(riderID)).Err(); err != nil {
		t.Fatalf("delete ping key: %v", err)
	}
	mustPing("ping after Redis lost the key")
	if online, epoch := riderOnlineState(t, env, riderID); !online || epoch != 9 {
		t.Fatalf("after Redis lost the key online state = (%v, %d), want (true, 9)", online, epoch)
	}
}

// Boundary coordinates are accepted, unknown fields (including a client
// supplied ts) are ignored, and the rider id in the path is matched
// case-insensitively while Redis keys keep the lowercase form.
func TestRiderLocation_BoundariesAndIgnoredFields(t *testing.T) {
	env := newOrderTestEnv(t)
	actors := env.seedCity(t, "RiderLocationBoundaryCity")
	riderID, riderToken := seedLocationRider(t, env, actors.cityID)
	receivedAt := time.Date(2026, 12, 26, 12, 45, 30, 123000000, time.UTC)
	registerRiderRoutes(env, clock.NewFake(receivedAt))
	ctx := context.Background()

	for _, body := range []string{
		`{"lat":0,"lng":0}`,
		`{"lat":-90,"lng":-180}`,
		`{"lat":90,"lng":180}`,
		`{"lat":-0.0,"lng":0.0}`,
	} {
		if rec := postRiderLocation(env.router, riderToken, riderID, body); rec.Code != http.StatusNoContent {
			t.Fatalf("body %s: status = %d, want 204; body=%s", body, rec.Code, rec.Body.String())
		}
	}

	// pos.ts is the server's receive time; the client's ts is ignored.
	if rec := postRiderLocation(env.router, riderToken, strings.ToUpper(riderID), `{"lat":12.9716,"lng":77.5946,"ts":1700000000,"accuracy":12}`); rec.Code != http.StatusNoContent {
		t.Fatalf("uppercase path id and extra fields: status = %d, want 204; body=%s", rec.Code, rec.Body.String())
	}
	position, err := env.redis.HGetAll(ctx, platformredis.PosKey(riderID)).Result()
	if err != nil {
		t.Fatalf("HGetAll rider position: %v", err)
	}
	if len(position) != 3 || position["lat"] != "12.9716" || position["lng"] != "77.5946" || position["ts"] != fmt.Sprint(receivedAt.UnixMilli()) {
		t.Fatalf("position = %#v, want only lat, lng and the server timestamp", position)
	}
	if exists := env.redis.Exists(ctx, platformredis.PosKey(strings.ToUpper(riderID)), platformredis.PingKey(strings.ToUpper(riderID))).Val(); exists != 0 {
		t.Fatalf("uppercase rider id produced %d Redis keys, want 0", exists)
	}
}

func TestRiderLocation_RejectsUnauthorizedAndInvalidRequests(t *testing.T) {
	env := newOrderTestEnv(t)
	actors := env.seedCity(t, "RiderLocationValidationCity")
	riderID, riderToken := seedLocationRider(t, env, actors.cityID)
	registerRiderRoutes(env, nil)

	expiredToken, err := env.auth.Issue(riderID, auth.RoleRider, actors.cityID, testTokenTime.Add(-time.Minute))
	if err != nil {
		t.Fatalf("issue expired token: %v", err)
	}

	tests := []struct {
		name       string
		token      string
		pathID     string
		body       string
		statusCode int
		errorCode  string
	}{
		{"missing bearer", "", riderID, `{"lat":12,"lng":77}`, http.StatusUnauthorized, CodeUnauthorized},
		{"expired token", expiredToken, riderID, `{"lat":12,"lng":77}`, http.StatusUnauthorized, CodeUnauthorized},
		{"customer role", actors.custToken, riderID, `{"lat":12,"lng":77}`, http.StatusForbidden, CodeForbidden},
		{"restaurant role", issueTestToken(t, env.auth, actors.restaurantID, auth.RoleRestaurant, actors.cityID), riderID, `{"lat":12,"lng":77}`, http.StatusForbidden, CodeForbidden},
		{"admin role", issueTestToken(t, env.auth, auth.AdminSubjectID, auth.RoleAdmin, ""), riderID, `{"lat":12,"lng":77}`, http.StatusForbidden, CodeForbidden},
		{"non-UUID city claim", issueTestToken(t, env.auth, riderID, auth.RoleRider, "not-a-uuid"), riderID, `{"lat":12,"lng":77}`, http.StatusUnauthorized, CodeUnauthorized},
		{"non-UUID subject", issueTestToken(t, env.auth, "not-a-uuid", auth.RoleRider, actors.cityID), riderID, `{"lat":12,"lng":77}`, http.StatusUnauthorized, CodeUnauthorized},
		{"different rider", riderToken, "99999999-9999-4999-8999-999999999999", `{"lat":12,"lng":77}`, http.StatusForbidden, CodeForbidden},
		{"invalid rider id", riderToken, "not-a-uuid", `{"lat":12,"lng":77}`, http.StatusBadRequest, CodeValidationError},
		{"empty body", riderToken, riderID, ``, http.StatusBadRequest, CodeValidationError},
		{"malformed body", riderToken, riderID, `{`, http.StatusBadRequest, CodeValidationError},
		{"json array", riderToken, riderID, `[12,77]`, http.StatusBadRequest, CodeValidationError},
		{"json null", riderToken, riderID, `null`, http.StatusBadRequest, CodeValidationError},
		{"trailing json", riderToken, riderID, `{"lat":12,"lng":77} {}`, http.StatusBadRequest, CodeValidationError},
		{"missing latitude", riderToken, riderID, `{"lng":77}`, http.StatusBadRequest, CodeValidationError},
		{"missing longitude", riderToken, riderID, `{"lat":12}`, http.StatusBadRequest, CodeValidationError},
		{"null latitude", riderToken, riderID, `{"lat":null,"lng":77}`, http.StatusBadRequest, CodeValidationError},
		{"string latitude", riderToken, riderID, `{"lat":"12","lng":77}`, http.StatusBadRequest, CodeValidationError},
		{"latitude out of range", riderToken, riderID, `{"lat":91,"lng":77}`, http.StatusBadRequest, CodeValidationError},
		{"longitude out of range", riderToken, riderID, `{"lat":12,"lng":-181}`, http.StatusBadRequest, CodeValidationError},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rec := postRiderLocation(env.router, tc.token, tc.pathID, tc.body)
			requireErrorEnvelope(t, rec, tc.statusCode, tc.errorCode)
		})
	}

	if online, epoch := riderOnlineState(t, env, riderID); online || epoch != 0 {
		t.Fatalf("rider online state after rejected requests = (%v, %d), want (false, 0)", online, epoch)
	}
	requireNoRiderKeys(t, env, actors.cityID, riderID)
}

// A token whose subject is not a rider of the token's city is rejected with
// 401 and leaves nothing in Redis: neither for a rider row that does not
// exist, nor for a real rider pinging under another city's claim.
func TestRiderLocation_UnknownRiderAndCityMismatchLeaveNoKeys(t *testing.T) {
	env := newOrderTestEnv(t)
	cityA := env.seedCity(t, "RiderLocationCityA")
	cityB := env.seedCity(t, "RiderLocationCityB")
	registerRiderRoutes(env, nil)

	t.Run("unknown rider", func(t *testing.T) {
		ghostID := "99999999-9999-4999-8999-999999999999"
		t.Cleanup(func() { removeRiderKeys(t, env, cityA.cityID, ghostID) })
		token := issueTestToken(t, env.auth, ghostID, auth.RoleRider, cityA.cityID)

		rec := postRiderLocation(env.router, token, ghostID, `{"lat":12.97,"lng":77.59}`)
		requireErrorEnvelope(t, rec, http.StatusUnauthorized, CodeUnauthorized)
		requireNoRiderKeys(t, env, cityA.cityID, ghostID)
	})

	t.Run("city claim differs from the rider's city", func(t *testing.T) {
		riderID, _ := seedLocationRider(t, env, cityA.cityID)
		token := issueTestToken(t, env.auth, riderID, auth.RoleRider, cityB.cityID)

		rec := postRiderLocation(env.router, token, riderID, `{"lat":12.97,"lng":77.59}`)
		requireErrorEnvelope(t, rec, http.StatusUnauthorized, CodeUnauthorized)
		requireNoRiderKeys(t, env, cityA.cityID, riderID)
		requireNoRiderKeys(t, env, cityB.cityID, riderID)
		if online, epoch := riderOnlineState(t, env, riderID); online || epoch != 0 {
			t.Fatalf("rider online state after a foreign-city ping = (%v, %d), want (false, 0)", online, epoch)
		}
	})
}

func TestRiderLocation_RedisFailureReturnsInternalError(t *testing.T) {
	env := newOrderTestEnv(t)
	actors := env.seedCity(t, "RiderLocationRedisFailureCity")
	riderID, riderToken := seedLocationRider(t, env, actors.cityID)
	client := platformredis.NewClient("127.0.0.1:1")
	defer client.Close()

	router := NewRouter(env.auth)
	router.RegisterRiders(riders.NewService(
		riders.NewStore(env.pool),
		platformredis.NewRiderLocationStore(client),
	))
	rec := postRiderLocation(router, riderToken, riderID, `{"lat":12,"lng":77}`)
	requireErrorEnvelope(t, rec, http.StatusInternalServerError, codeInternalError)

	if online, epoch := riderOnlineState(t, env, riderID); online || epoch != 0 {
		t.Fatalf("rider online state after Redis failure = (%v, %d), want (false, 0)", online, epoch)
	}
	requireNoRiderKeys(t, env, actors.cityID, riderID)
}

// When the Postgres online transition fails the ping is a 500 and its ping
// key is removed, so the next ping retries the transition. With the key left
// in place every later ping would look like steady state and the rider would
// stay offline in Postgres for as long as they kept pinging.
func TestRiderLocation_PostgresFailureClearsPingAndRecovers(t *testing.T) {
	env := newOrderTestEnv(t)
	actors := env.seedCity(t, "RiderLocationPostgresFailureCity")
	riderID, riderToken := seedLocationRider(t, env, actors.cityID)
	ctx := context.Background()
	if _, err := env.pool.Exec(ctx, `
		ALTER TABLE riders
		ADD CONSTRAINT rider_location_reject_online CHECK (is_online = false)`); err != nil {
		t.Fatalf("add Postgres failure constraint: %v", err)
	}
	registerRiderRoutes(env, nil)

	rec := postRiderLocation(env.router, riderToken, riderID, `{"lat":12.97,"lng":77.59}`)
	requireErrorEnvelope(t, rec, http.StatusInternalServerError, codeInternalError)

	if online, epoch := riderOnlineState(t, env, riderID); online || epoch != 0 {
		t.Fatalf("rider online state after failed Postgres transition = (%v, %d), want (false, 0)", online, epoch)
	}
	if exists := env.redis.Exists(ctx, platformredis.PingKey(riderID)).Val(); exists != 0 {
		t.Fatalf("ping key exists after Postgres failure = %d, want 0", exists)
	}
	// The position is real data and is kept; only the presence is rolled back.
	if exists := env.redis.Exists(ctx, platformredis.PosKey(riderID)).Val(); exists != 1 {
		t.Fatalf("position key exists after Postgres failure = %d, want 1", exists)
	}

	if _, err := env.pool.Exec(ctx, `ALTER TABLE riders DROP CONSTRAINT rider_location_reject_online`); err != nil {
		t.Fatalf("drop Postgres failure constraint: %v", err)
	}
	rec = postRiderLocation(env.router, riderToken, riderID, `{"lat":12.97,"lng":77.59}`)
	if rec.Code != http.StatusNoContent {
		t.Fatalf("recovery ping status = %d, want 204; body=%s", rec.Code, rec.Body.String())
	}
	if online, epoch := riderOnlineState(t, env, riderID); !online || epoch != 1 {
		t.Fatalf("rider online state after recovery ping = (%v, %d), want (true, 1)", online, epoch)
	}
	if exists := env.redis.Exists(ctx, platformredis.PingKey(riderID)).Val(); exists != 1 {
		t.Fatalf("ping key exists after recovery ping = %d, want 1", exists)
	}
}
