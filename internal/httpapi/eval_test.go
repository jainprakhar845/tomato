package httpapi

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/jainprakhar845/tomato/internal/auth"
	"github.com/jainprakhar845/tomato/internal/eval"
	"github.com/jainprakhar845/tomato/internal/orders"
	"github.com/jainprakhar845/tomato/internal/platform/clock"
	platformredis "github.com/jainprakhar845/tomato/internal/platform/redis"
	"github.com/jainprakhar845/tomato/internal/riders"
)

func registerEvalRoutes(env orderTestEnv, clk clock.Clock) {
	locStore := platformredis.NewRiderLocationStore(env.redis)
	svc := eval.NewService(eval.NewStore(env.pool), env.auth, locStore)
	if clk != nil {
		svc = svc.WithClock(clk)
	}
	env.router.RegisterEval(svc)
}

func postJSON(router http.Handler, path, token, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, path, bytes.NewBufferString(body))
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	return rec
}

func decodeJWTExp(t *testing.T, token string) int64 {
	t.Helper()
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		t.Fatalf("token %q does not have 3 JWT segments", token)
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		t.Fatalf("decode JWT payload: %v", err)
	}
	var claims struct {
		Exp int64 `json:"exp"`
	}
	if err := json.Unmarshal(payload, &claims); err != nil {
		t.Fatalf("unmarshal JWT payload: %v", err)
	}
	return claims.Exp
}

func evalHaversineMeters(lat1, lng1, lat2, lng2 float64) float64 {
	const earthRadiusM = 6371000.0
	p1 := lat1 * math.Pi / 180.0
	p2 := lat2 * math.Pi / 180.0
	dp := (lat2 - lat1) * math.Pi / 180.0
	dl := (lng2 - lng1) * math.Pi / 180.0
	h := math.Sin(dp/2)*math.Sin(dp/2) +
		math.Cos(p1)*math.Cos(p2)*math.Sin(dl/2)*math.Sin(dl/2)
	return 2 * earthRadiusM * math.Asin(math.Sqrt(h))
}

func cleanupEvalActors(t *testing.T, env orderTestEnv, cityID string, riderIDs, restaurantIDs, customerIDs []string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for _, id := range riderIDs {
		_ = env.redis.ZRem(ctx, platformredis.GeoRidersKey(cityID), id).Err()
		_ = env.redis.Del(ctx, platformredis.PosKey(id), platformredis.PingKey(id)).Err()
		_, _ = env.pool.Exec(ctx, `DELETE FROM riders WHERE id = $1`, id)
	}
	for _, id := range customerIDs {
		_, _ = env.pool.Exec(ctx, `DELETE FROM orders WHERE customer_id = $1`, id)
		_, _ = env.pool.Exec(ctx, `DELETE FROM customers WHERE id = $1`, id)
	}
	for _, id := range restaurantIDs {
		_, _ = env.pool.Exec(ctx, `DELETE FROM orders WHERE restaurant_id = $1`, id)
		_, _ = env.pool.Exec(ctx, `DELETE FROM restaurants WHERE id = $1`, id)
	}
}

func TestEvalRoutes_NotMountedReturns404(t *testing.T) {
	router := NewRouter(newTestAuthService())
	for _, path := range []string{"/api/eval/actors", "/api/eval/admin"} {
		rec := postJSON(router, path, "", `{}`)
		requireErrorEnvelope(t, rec, http.StatusNotFound, CodeNotFound)
	}
}

func TestEvalActors_ExactShapeOnlineAndTokensWork(t *testing.T) {
	env := newOrderTestEnv(t)
	now := testTokenTime
	clk := clock.NewFake(now)
	env.auth = auth.NewService("test-secret", clk)
	env.router = NewRouter(env.auth)
	env.router.RegisterOrders(orders.NewService(orders.NewStore(env.pool)).WithClock(clk), nil)
	env.router.RegisterRiders(riders.NewService(riders.NewStore(env.pool), platformredis.NewRiderLocationStore(env.redis)).WithClock(clk))
	registerEvalRoutes(env, clk)

	rec := postJSON(env.router, "/api/eval/actors", "", `{"riders":3,"restaurants":1,"customers":2,"near":{"lat":12.9716,"lng":77.5946},"rider_capacity":3}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}

	// Verify exact top-level keys and nested keys match docs/BRIEF.md.
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(rec.Body.Bytes(), &raw); err != nil {
		t.Fatalf("unmarshal response: %v", err)
	}
	if len(raw) != 3 {
		t.Fatalf("top-level keys = %v, want exactly riders, restaurants, customers", raw)
	}

	var resp struct {
		Riders      []map[string]any `json:"riders"`
		Restaurants []map[string]any `json:"restaurants"`
		Customers   []map[string]any `json:"customers"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("unmarshal typed response: %v", err)
	}
	if len(resp.Riders) != 3 || len(resp.Restaurants) != 1 || len(resp.Customers) != 2 {
		t.Fatalf("counts = (%d, %d, %d), want (3, 1, 2)", len(resp.Riders), len(resp.Restaurants), len(resp.Customers))
	}

	riderIDs := make([]string, 0, len(resp.Riders))
	riderTokens := make([]string, 0, len(resp.Riders))
	for i, r := range resp.Riders {
		if len(r) != 3 {
			t.Fatalf("rider[%d] keys = %v, want id, token, capacity", i, r)
		}
		id, _ := r["id"].(string)
		tok, _ := r["token"].(string)
		capVal, _ := r["capacity"].(float64)
		if !isValidUUID(id) || tok == "" || int(capVal) != 3 {
			t.Fatalf("rider[%d] = %#v, invalid", i, r)
		}
		if gotExp := decodeJWTExp(t, tok); gotExp != now.Add(auth.ActorTokenTTL).Unix() {
			t.Fatalf("rider[%d] exp = %d, want %d", i, gotExp, now.Add(auth.ActorTokenTTL).Unix())
		}
		riderIDs = append(riderIDs, id)
		riderTokens = append(riderTokens, tok)
	}

	restIDs := make([]string, 0, len(resp.Restaurants))
	restToken := ""
	for i, r := range resp.Restaurants {
		if len(r) != 2 {
			t.Fatalf("restaurant[%d] keys = %v, want id, token", i, r)
		}
		id, _ := r["id"].(string)
		tok, _ := r["token"].(string)
		if !isValidUUID(id) || tok == "" {
			t.Fatalf("restaurant[%d] = %#v, invalid", i, r)
		}
		restIDs = append(restIDs, id)
		restToken = tok
	}

	custIDs := make([]string, 0, len(resp.Customers))
	custToken := ""
	for i, c := range resp.Customers {
		if len(c) != 2 {
			t.Fatalf("customer[%d] keys = %v, want id, token", i, c)
		}
		id, _ := c["id"].(string)
		tok, _ := c["token"].(string)
		if !isValidUUID(id) || tok == "" {
			t.Fatalf("customer[%d] = %#v, invalid", i, c)
		}
		custIDs = append(custIDs, id)
		custToken = tok
	}

	var cityID string
	if err := env.pool.QueryRow(context.Background(), `SELECT id FROM cities WHERE name = $1`, eval.EvalCityName).Scan(&cityID); err != nil {
		t.Fatalf("lookup eval city: %v", err)
	}
	t.Cleanup(func() { cleanupEvalActors(t, env, cityID, riderIDs, restIDs, custIDs) })

	// Every rider is online in Postgres, present in Redis with ping/pos, and within 500 m.
	ctx := context.Background()
	geoResults, err := env.redis.GeoRadius(ctx, platformredis.GeoRidersKey(cityID), 77.5946, 12.9716, &redis.GeoRadiusQuery{
		Radius:    0.5,
		Unit:      "km",
		WithCoord: true,
	}).Result()
	if err != nil {
		t.Fatalf("GeoRadius: %v", err)
	}
	found := make(map[string]redis.GeoLocation, len(geoResults))
	for _, g := range geoResults {
		found[g.Name] = g
	}
	for _, id := range riderIDs {
		var online bool
		var epoch int64
		var capacity int
		if err := env.pool.QueryRow(ctx, `SELECT is_online, online_epoch, capacity FROM riders WHERE id = $1`, id).Scan(&online, &epoch, &capacity); err != nil {
			t.Fatalf("query rider %s: %v", id, err)
		}
		if !online || epoch != 1 || capacity != 3 {
			t.Fatalf("rider %s db state = (online=%v, epoch=%d, cap=%d), want (true, 1, 3)", id, online, epoch, capacity)
		}
		if env.redis.Exists(ctx, platformredis.PingKey(id), platformredis.PosKey(id)).Val() != 2 {
			t.Fatalf("rider %s missing ping or pos key in Redis", id)
		}
		g, ok := found[id]
		if !ok {
			t.Fatalf("rider %s not found within 500 m GEO radius", id)
		}
		if dist := evalHaversineMeters(12.9716, 77.5946, g.Latitude, g.Longitude); dist > 500.0 {
			t.Fatalf("rider %s distance = %v m > 500 m", id, dist)
		}
	}

	// Customer token creates an order; restaurant token reads it.
	createRec := postOrder(env.router, custToken, "eval-idem-1", `{"restaurant_id":"`+restIDs[0]+`","lat":12.972,"lng":77.595,"total":25}`)
	if createRec.Code != http.StatusCreated {
		t.Fatalf("customer create order status = %d, want 201; body=%s", createRec.Code, createRec.Body.String())
	}
	created := decodeOrderBody(t, createRec)
	createdID, _ := created["id"].(string)
	getRec := getOrderReq(env.router, restToken, createdID)
	if getRec.Code != http.StatusOK {
		t.Fatalf("restaurant get order status = %d, want 200; body=%s", getRec.Code, getRec.Body.String())
	}

	// Rider token sends a location ping; steady state leaves online_epoch at 1.
	pingRec := postRiderLocation(env.router, riderTokens[0], riderIDs[0], `{"lat":12.9718,"lng":77.5948}`)
	if pingRec.Code != http.StatusNoContent {
		t.Fatalf("rider ping status = %d, want 204; body=%s", pingRec.Code, pingRec.Body.String())
	}
	var epochAfter int64
	if err := env.pool.QueryRow(ctx, `SELECT online_epoch FROM riders WHERE id = $1`, riderIDs[0]).Scan(&epochAfter); err != nil {
		t.Fatalf("query rider epoch after ping: %v", err)
	}
	if epochAfter != 1 {
		t.Fatalf("rider online_epoch after steady-state ping = %d, want 1", epochAfter)
	}

	// Admin token endpoint returns fixed AdminSubjectID with ~48 h exp and authenticates as admin.
	adminRec := postJSON(env.router, "/api/eval/admin", "", `ignored`)
	if adminRec.Code != http.StatusOK {
		t.Fatalf("eval admin status = %d, want 200; body=%s", adminRec.Code, adminRec.Body.String())
	}
	var adminResp struct {
		ID    string `json:"id"`
		Token string `json:"token"`
	}
	if err := json.Unmarshal(adminRec.Body.Bytes(), &adminResp); err != nil {
		t.Fatalf("unmarshal admin response: %v", err)
	}
	if adminResp.ID != auth.AdminSubjectID {
		t.Fatalf("admin id = %q, want %q", adminResp.ID, auth.AdminSubjectID)
	}
	if gotExp := decodeJWTExp(t, adminResp.Token); gotExp != now.Add(auth.AdminTokenTTL).Unix() {
		t.Fatalf("admin exp = %d, want %d", gotExp, now.Add(auth.AdminTokenTTL).Unix())
	}
	adminGetRec := getOrderReq(env.router, adminResp.Token, createdID)
	if adminGetRec.Code != http.StatusOK {
		t.Fatalf("admin get order status = %d, want 200; body=%s", adminGetRec.Code, adminGetRec.Body.String())
	}
}

func TestEvalActors_DefaultsCapacityTo2AndEmptySlicesAreArrays(t *testing.T) {
	env := newOrderTestEnv(t)
	registerEvalRoutes(env, clock.NewFake(testTokenTime))

	rec := postJSON(env.router, "/api/eval/actors", "", `{"riders":1,"near":{"lat":12.9716,"lng":77.5946}}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}

	var resp struct {
		Riders      []evalRiderDTO `json:"riders"`
		Restaurants []evalActorDTO `json:"restaurants"`
		Customers   []evalActorDTO `json:"customers"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("unmarshal response: %v", err)
	}
	if len(resp.Riders) != 1 || resp.Riders[0].Capacity != eval.DefaultRiderCapacity {
		t.Fatalf("riders = %#v, want 1 rider with default capacity %d", resp.Riders, eval.DefaultRiderCapacity)
	}
	if resp.Restaurants == nil || len(resp.Restaurants) != 0 {
		t.Fatalf("restaurants = %#v, want empty non-nil slice", resp.Restaurants)
	}
	if resp.Customers == nil || len(resp.Customers) != 0 {
		t.Fatalf("customers = %#v, want empty non-nil slice", resp.Customers)
	}
	if !strings.Contains(rec.Body.String(), `"restaurants":[]`) || !strings.Contains(rec.Body.String(), `"customers":[]`) {
		t.Fatalf("body = %s, want empty JSON arrays, not null", rec.Body.String())
	}

	var cityID string
	if err := env.pool.QueryRow(context.Background(), `SELECT id FROM cities WHERE name = $1`, eval.EvalCityName).Scan(&cityID); err != nil {
		t.Fatalf("lookup eval city: %v", err)
	}
	t.Cleanup(func() { cleanupEvalActors(t, env, cityID, []string{resp.Riders[0].ID}, nil, nil) })
}

func TestEvalActors_RejectsInvalidRequests(t *testing.T) {
	env := newOrderTestEnv(t)
	registerEvalRoutes(env, clock.NewFake(testTokenTime))

	tests := []struct {
		name string
		body string
	}{
		{"empty body", ``},
		{"malformed json", `{`},
		{"json array", `[]`},
		{"missing near", `{"riders":1}`},
		{"missing near.lat", `{"riders":1,"near":{"lng":77.5}}`},
		{"missing near.lng", `{"riders":1,"near":{"lat":12.9}}`},
		{"out of range lat", `{"riders":1,"near":{"lat":91,"lng":77.5}}`},
		{"out of range lng", `{"riders":1,"near":{"lat":12.9,"lng":-181}}`},
		{"negative riders", `{"riders":-1,"near":{"lat":12.9,"lng":77.5}}`},
		{"negative restaurants", `{"restaurants":-1,"near":{"lat":12.9,"lng":77.5}}`},
		{"negative customers", `{"customers":-1,"near":{"lat":12.9,"lng":77.5}}`},
		{"zero rider_capacity", `{"riders":1,"near":{"lat":12.9,"lng":77.5},"rider_capacity":0}`},
		{"negative rider_capacity", `{"riders":1,"near":{"lat":12.9,"lng":77.5},"rider_capacity":-2}`},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rec := postJSON(env.router, "/api/eval/actors", "", tc.body)
			requireErrorEnvelope(t, rec, http.StatusBadRequest, CodeValidationError)
		})
	}
}

func TestEvalActors_RedisFailureReturns500(t *testing.T) {
	env := newOrderTestEnv(t)
	badRedis := platformredis.NewClient("127.0.0.1:1")
	defer badRedis.Close()

	router := NewRouter(env.auth)
	router.RegisterEval(eval.NewService(eval.NewStore(env.pool), env.auth, platformredis.NewRiderLocationStore(badRedis)))

	rec := postJSON(router, "/api/eval/actors", "", `{"riders":1,"near":{"lat":12.97,"lng":77.59}}`)
	requireErrorEnvelope(t, rec, http.StatusInternalServerError, codeInternalError)
}
