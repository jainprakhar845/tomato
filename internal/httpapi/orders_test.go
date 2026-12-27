package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	goredis "github.com/redis/go-redis/v9"

	migrations "github.com/jainprakhar845/tomato/db/migrations"
	"github.com/jainprakhar845/tomato/internal/auth"
	"github.com/jainprakhar845/tomato/internal/dispatch"
	"github.com/jainprakhar845/tomato/internal/orders"
	"github.com/jainprakhar845/tomato/internal/platform/postgres"
	"github.com/jainprakhar845/tomato/internal/platform/redis"
	"github.com/jainprakhar845/tomato/internal/testutil"
)

var httpOrdersSchemaSeq atomic.Uint64

type orderTestEnv struct {
	pool   *pgxpool.Pool
	redis  *goredis.Client
	auth   *auth.Service
	router *Router
}

type orderTestActors struct {
	cityID       string
	customerID   string
	restaurantID string
	custToken    string
}

func newOrderTestEnv(t *testing.T) orderTestEnv {
	t.Helper()
	base := testutil.DB(t)
	dsn := os.Getenv("TOMATO_TEST_DATABASE_URL")
	schema := fmt.Sprintf("httpapi_orders_test_%d_%d", os.Getpid(), httpOrdersSchemaSeq.Add(1))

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

	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatalf("parse test DSN: %v", err)
	}
	cfg.ConnConfig.RuntimeParams["search_path"] = schema
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatalf("open scoped pool: %v", err)
	}
	t.Cleanup(pool.Close)
	if err := postgres.Migrate(ctx, pool, migrations.FS); err != nil {
		t.Fatalf("migrate schema %s: %v", schema, err)
	}

	rdb := testutil.Redis(t)
	authn := newTestAuthService()
	router := NewRouter(authn)
	router.RegisterOrders(orders.NewService(orders.NewStore(pool)), redis.NewDispatchEnqueuer(rdb))
	return orderTestEnv{pool: pool, redis: rdb, auth: authn, router: router}
}

func (e orderTestEnv) seedCity(t *testing.T, name string) orderTestActors {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var a orderTestActors
	if err := e.pool.QueryRow(ctx, `INSERT INTO cities (name) VALUES ($1) RETURNING id`, name).Scan(&a.cityID); err != nil {
		t.Fatalf("seed city: %v", err)
	}
	if err := e.pool.QueryRow(ctx, `INSERT INTO customers (city_id, name) VALUES ($1, 'cust') RETURNING id`, a.cityID).Scan(&a.customerID); err != nil {
		t.Fatalf("seed customer: %v", err)
	}
	if err := e.pool.QueryRow(ctx, `INSERT INTO restaurants (city_id, name, lat, lng) VALUES ($1, 'rest', 12.97, 77.59) RETURNING id`, a.cityID).Scan(&a.restaurantID); err != nil {
		t.Fatalf("seed restaurant: %v", err)
	}
	a.custToken = issueTestToken(t, e.auth, a.customerID, auth.RoleCustomer, a.cityID)
	return a
}

func (e orderTestEnv) countOrders(t *testing.T) int {
	t.Helper()
	var n int
	if err := e.pool.QueryRow(context.Background(), `SELECT count(*) FROM orders`).Scan(&n); err != nil {
		t.Fatalf("count orders: %v", err)
	}
	return n
}

func postOrder(router http.Handler, token, idemKey, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, "/api/orders", bytes.NewBufferString(body))
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if idemKey != "" {
		req.Header.Set("Idempotency-Key", idemKey)
	}
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	return rec
}

func decodeOrderBody(t *testing.T, rec *httptest.ResponseRecorder) map[string]any {
	t.Helper()
	var body map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode order JSON: %v; raw=%s", err, rec.Body.String())
	}
	return body
}

func TestCreateOrder_201Then200ReplayAndUnknownFieldsIgnored(t *testing.T) {
	env := newOrderTestEnv(t)
	a := env.seedCity(t, "Mumbai")

	payload := fmt.Sprintf(`{"restaurant_id":%q,"lat":19.076,"lng":72.8777,"items":[{"item_id":"p1","name":"Vada Pav","qty":2,"price":25.5}],"extra_ignored":"ok"}`, a.restaurantID)

	rec1 := postOrder(env.router, a.custToken, "order-key-1", payload)
	if rec1.Code != http.StatusCreated {
		t.Fatalf("first POST status = %d, want 201; body=%s", rec1.Code, rec1.Body.String())
	}
	o1 := decodeOrderBody(t, rec1)
	if o1["id"] == "" || o1["status"] != "PLACED" || o1["total"] != float64(51) || o1["idempotency_key"] != "order-key-1" {
		t.Fatalf("unexpected order response: %#v", o1)
	}

	// Replay with equivalent nested delivery coordinates returns 200 with same order ID.
	replayPayload := fmt.Sprintf(`{"restaurant_id":%q,"delivery":{"lat":19.076,"lng":72.8777},"items":[{"item_id":"p1","name":"Vada Pav","qty":2,"price":25.50}]}`, a.restaurantID)
	rec2 := postOrder(env.router, a.custToken, "order-key-1", replayPayload)
	if rec2.Code != http.StatusOK {
		t.Fatalf("replay POST status = %d, want 200; body=%s", rec2.Code, rec2.Body.String())
	}
	o2 := decodeOrderBody(t, rec2)
	if o2["id"] != o1["id"] {
		t.Fatalf("replay id = %v, want %v", o2["id"], o1["id"])
	}
	if env.countOrders(t) != 1 {
		t.Fatalf("orders count = %d, want 1", env.countOrders(t))
	}
}

func TestCreateOrder_CoordinateShapes(t *testing.T) {
	env := newOrderTestEnv(t)
	a := env.seedCity(t, "Pune")

	cases := []struct {
		name string
		key  string
		body string
	}{
		{"flat", "k-flat", fmt.Sprintf(`{"restaurant_id":%q,"lat":18.52,"lng":73.85}`, a.restaurantID)},
		{"nested delivery", "k-del", fmt.Sprintf(`{"restaurant_id":%q,"delivery":{"lat":18.52,"lng":73.85}}`, a.restaurantID)},
		{"nested location", "k-loc", fmt.Sprintf(`{"restaurant_id":%q,"location":{"lat":18.52,"lng":73.85}}`, a.restaurantID)},
		{"matching flat and nested", "k-both", fmt.Sprintf(`{"restaurant_id":%q,"lat":18.52,"lng":73.85,"delivery":{"lat":18.52,"lng":73.85}}`, a.restaurantID)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := postOrder(env.router, a.custToken, tc.key, tc.body)
			if rec.Code != http.StatusCreated {
				t.Fatalf("status = %d, want 201; body=%s", rec.Code, rec.Body.String())
			}
		})
	}
}

// R1: N parallel POSTs with the same Idempotency-Key and body create one row
// and every response carries the same order id.
func TestOrderCreate_IdempotencyRace(t *testing.T) {
	env := newOrderTestEnv(t)
	a := env.seedCity(t, "Hyderabad")
	payload := fmt.Sprintf(`{"restaurant_id":%q,"location":{"lat":17.385,"lng":78.4867},"items":[{"qty":3,"price":100}],"total":300}`, a.restaurantID)

	const n = 12
	start := make(chan struct{})
	recs := make([]*httptest.ResponseRecorder, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			recs[idx] = postOrder(env.router, a.custToken, "r1-key", payload)
		}(i)
	}
	close(start)
	wg.Wait()

	var (
		orderID      string
		createdCount int
	)
	for i, rec := range recs {
		switch rec.Code {
		case http.StatusCreated:
			createdCount++
		case http.StatusOK:
		default:
			t.Fatalf("request %d status = %d, want 200 or 201; body=%s", i, rec.Code, rec.Body.String())
		}
		o := decodeOrderBody(t, rec)
		id, ok := o["id"].(string)
		if !ok || id == "" {
			t.Fatalf("request %d missing id: %#v", i, o)
		}
		if orderID == "" {
			orderID = id
		} else if id != orderID {
			t.Fatalf("request %d id = %q, want %q", i, id, orderID)
		}
	}
	if createdCount != 1 {
		t.Fatalf("createdCount = %d, want 1", createdCount)
	}
	if env.countOrders(t) != 1 {
		t.Fatalf("orders count = %d, want 1", env.countOrders(t))
	}
}

// R2: missing or blank Idempotency-Key returns 400 and creates no row.
func TestCreate_MissingIdempotencyKey(t *testing.T) {
	env := newOrderTestEnv(t)
	a := env.seedCity(t, "Chennai")
	payload := fmt.Sprintf(`{"restaurant_id":%q,"lat":13.08,"lng":80.27}`, a.restaurantID)

	for _, tc := range []struct {
		name string
		key  string
	}{
		{"missing header", ""},
		{"whitespace header", "   \t  "},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := postOrder(env.router, a.custToken, tc.key, payload)
			requireErrorEnvelope(t, rec, http.StatusBadRequest, CodeValidationError)
		})
	}
	if env.countOrders(t) != 0 {
		t.Fatalf("orders count = %d, want 0", env.countOrders(t))
	}
}

// R3: reusing an Idempotency-Key with a different body returns 409
// IDEMPOTENCY_KEY_REUSED and leaves the original order unchanged.
func TestCreate_IdempotencyKeyReusedWithDifferentBody(t *testing.T) {
	env := newOrderTestEnv(t)
	a := env.seedCity(t, "Kolkata")

	var otherRestaurantID string
	if err := env.pool.QueryRow(context.Background(), `INSERT INTO restaurants (city_id, name, lat, lng) VALUES ($1, 'rest-2', 22.58, 88.37) RETURNING id`, a.cityID).Scan(&otherRestaurantID); err != nil {
		t.Fatalf("seed second restaurant: %v", err)
	}

	origBody := fmt.Sprintf(`{"restaurant_id":%q,"lat":22.57,"lng":88.36,"items":[{"item_id":"i1","name":"Biryani","qty":2,"price":75}],"total":150}`, a.restaurantID)
	rec1 := postOrder(env.router, a.custToken, "r3-key", origBody)
	if rec1.Code != http.StatusCreated {
		t.Fatalf("first POST status = %d, want 201; body=%s", rec1.Code, rec1.Body.String())
	}
	orig := decodeOrderBody(t, rec1)

	diffBodies := []struct {
		name string
		body string
	}{
		{"different restaurant", fmt.Sprintf(`{"restaurant_id":%q,"lat":22.57,"lng":88.36,"items":[{"item_id":"i1","name":"Biryani","qty":2,"price":75}],"total":150}`, otherRestaurantID)},
		{"different total", fmt.Sprintf(`{"restaurant_id":%q,"lat":22.57,"lng":88.36,"items":[{"item_id":"i1","name":"Biryani","qty":2,"price":75}],"total":151}`, a.restaurantID)},
		{"different coordinates", fmt.Sprintf(`{"restaurant_id":%q,"lat":22.58,"lng":88.36,"items":[{"item_id":"i1","name":"Biryani","qty":2,"price":75}],"total":150}`, a.restaurantID)},
		{"different items", fmt.Sprintf(`{"restaurant_id":%q,"lat":22.57,"lng":88.36,"items":[{"item_id":"i2","name":"Roll","qty":1,"price":150}],"total":150}`, a.restaurantID)},
	}
	for _, tc := range diffBodies {
		t.Run(tc.name, func(t *testing.T) {
			rec := postOrder(env.router, a.custToken, "r3-key", tc.body)
			requireErrorEnvelope(t, rec, http.StatusConflict, CodeIdempotencyKeyReused)
		})
	}

	var (
		status       string
		restaurantID string
		customerID   string
		idemKey      string
		lat, lng     float64
		storedTotal  float64
	)
	if err := env.pool.QueryRow(context.Background(), `
		SELECT status, restaurant_id, customer_id, idempotency_key, delivery_lat, delivery_lng, total
		FROM orders WHERE id = $1`, orig["id"]).Scan(&status, &restaurantID, &customerID, &idemKey, &lat, &lng, &storedTotal); err != nil {
		t.Fatalf("load original order: %v", err)
	}
	if status != "PLACED" {
		t.Fatalf("original order status = %q, want PLACED", status)
	}
	if restaurantID != a.restaurantID {
		t.Fatalf("original order restaurant_id = %q, want %q", restaurantID, a.restaurantID)
	}
	if customerID != a.customerID {
		t.Fatalf("original order customer_id = %q, want %q", customerID, a.customerID)
	}
	if idemKey != "r3-key" {
		t.Fatalf("original order idempotency_key = %q, want r3-key", idemKey)
	}
	if lat != 22.57 || lng != 88.36 {
		t.Fatalf("original order coords = (%v, %v), want (22.57, 88.36)", lat, lng)
	}
	if storedTotal != 150 {
		t.Fatalf("original order total = %v, want 150", storedTotal)
	}

	var itemCount int
	if err := env.pool.QueryRow(context.Background(), `SELECT count(*) FROM order_items WHERE order_id = $1`, orig["id"]).Scan(&itemCount); err != nil {
		t.Fatalf("count order_items: %v", err)
	}
	if itemCount != 1 {
		t.Fatalf("original order_items count = %d, want 1", itemCount)
	}
	var (
		itemID, itemName string
		itemQty          int
		itemPrice        float64
	)
	if err := env.pool.QueryRow(context.Background(), `SELECT item_id, name, qty, unit_price FROM order_items WHERE order_id = $1 AND seq = 1`, orig["id"]).Scan(&itemID, &itemName, &itemQty, &itemPrice); err != nil {
		t.Fatalf("load original order item: %v", err)
	}
	if itemID != "i1" || itemName != "Biryani" || itemQty != 2 || itemPrice != 75 {
		t.Fatalf("original order item = (%q, %q, %d, %v), want (i1, Biryani, 2, 75)", itemID, itemName, itemQty, itemPrice)
	}

	if env.countOrders(t) != 1 {
		t.Fatalf("orders count = %d, want 1", env.countOrders(t))
	}
}

func TestCreateOrder_SameKeyDifferentCustomerCreatesSeparateOrder(t *testing.T) {
	env := newOrderTestEnv(t)
	a := env.seedCity(t, "Bengaluru")

	var cust2ID string
	if err := env.pool.QueryRow(context.Background(), `INSERT INTO customers (city_id, name) VALUES ($1, 'cust-2') RETURNING id`, a.cityID).Scan(&cust2ID); err != nil {
		t.Fatalf("seed second customer: %v", err)
	}
	cust2Token := issueTestToken(t, env.auth, cust2ID, auth.RoleCustomer, a.cityID)
	body := fmt.Sprintf(`{"restaurant_id":%q,"lat":12.97,"lng":77.59,"total":100}`, a.restaurantID)

	rec1 := postOrder(env.router, a.custToken, "shared-http-key", body)
	if rec1.Code != http.StatusCreated {
		t.Fatalf("customer 1 status = %d, want 201; body=%s", rec1.Code, rec1.Body.String())
	}
	rec2 := postOrder(env.router, cust2Token, "shared-http-key", body)
	if rec2.Code != http.StatusCreated {
		t.Fatalf("customer 2 status = %d, want 201; body=%s", rec2.Code, rec2.Body.String())
	}

	o1 := decodeOrderBody(t, rec1)
	o2 := decodeOrderBody(t, rec2)
	if o1["id"] == o2["id"] {
		t.Fatalf("distinct customers got same order id %v", o1["id"])
	}
	if env.countOrders(t) != 2 {
		t.Fatalf("orders count = %d, want 2", env.countOrders(t))
	}
}

func TestCreateOrder_AuthAndCrossCityAndNotFound(t *testing.T) {
	env := newOrderTestEnv(t)
	cityA := env.seedCity(t, "CityA")
	cityB := env.seedCity(t, "CityB")
	validBody := fmt.Sprintf(`{"restaurant_id":%q,"lat":12.97,"lng":77.59}`, cityA.restaurantID)

	t.Run("missing bearer token returns 401", func(t *testing.T) {
		rec := postOrder(env.router, "", "auth-1", validBody)
		requireErrorEnvelope(t, rec, http.StatusUnauthorized, CodeUnauthorized)
	})

	for _, role := range []auth.Role{auth.RoleRestaurant, auth.RoleRider, auth.RoleAdmin} {
		t.Run("wrong role returns 403/"+string(role), func(t *testing.T) {
			sub := "11111111-1111-4111-8111-111111111111"
			city := cityA.cityID
			if role == auth.RoleAdmin {
				sub = auth.AdminSubjectID
				city = ""
			}
			tok := issueTestToken(t, env.auth, sub, role, city)
			rec := postOrder(env.router, tok, "auth-role", validBody)
			requireErrorEnvelope(t, rec, http.StatusForbidden, CodeForbidden)
		})
	}

	t.Run("unknown customer UUID returns 401", func(t *testing.T) {
		tok := issueTestToken(t, env.auth, "99999999-9999-4999-8999-999999999999", auth.RoleCustomer, cityA.cityID)
		rec := postOrder(env.router, tok, "auth-unknown-cust", validBody)
		requireErrorEnvelope(t, rec, http.StatusUnauthorized, CodeUnauthorized)
	})

	t.Run("non-UUID customer sub returns 401", func(t *testing.T) {
		tok := issueTestToken(t, env.auth, "not-a-uuid", auth.RoleCustomer, cityA.cityID)
		rec := postOrder(env.router, tok, "auth-bad-cust", validBody)
		requireErrorEnvelope(t, rec, http.StatusUnauthorized, CodeUnauthorized)
	})

	t.Run("cross-city restaurant returns 403", func(t *testing.T) {
		crossBody := fmt.Sprintf(`{"restaurant_id":%q,"lat":12.97,"lng":77.59}`, cityB.restaurantID)
		rec := postOrder(env.router, cityA.custToken, "cross-city", crossBody)
		requireErrorEnvelope(t, rec, http.StatusForbidden, CodeForbidden)
	})

	t.Run("unknown restaurant returns 404", func(t *testing.T) {
		missingRest := `{"restaurant_id":"77777777-7777-4777-8777-777777777777","lat":12.97,"lng":77.59}`
		rec := postOrder(env.router, cityA.custToken, "missing-rest", missingRest)
		requireErrorEnvelope(t, rec, http.StatusNotFound, CodeNotFound)
	})
}

func TestCreateOrder_ValidationFailures(t *testing.T) {
	env := newOrderTestEnv(t)
	a := env.seedCity(t, "Jaipur")

	cases := []struct {
		name string
		body string
	}{
		{"empty body", ``},
		{"malformed json", `{`},
		{"json array", `[]`},
		{"json null", `null`},
		{"trailing json", fmt.Sprintf(`{"restaurant_id":%q,"lat":12.97,"lng":77.59} {}`, a.restaurantID)},
		{"missing restaurant_id", `{"lat":12.97,"lng":77.59}`},
		{"invalid restaurant_id uuid", `{"restaurant_id":"bad-id","lat":12.97,"lng":77.59}`},
		{"missing coordinates", fmt.Sprintf(`{"restaurant_id":%q}`, a.restaurantID)},
		{"partial flat lat only", fmt.Sprintf(`{"restaurant_id":%q,"lat":12.97}`, a.restaurantID)},
		{"partial nested lng only", fmt.Sprintf(`{"restaurant_id":%q,"delivery":{"lng":77.59}}`, a.restaurantID)},
		{"conflicting flat and nested coords", fmt.Sprintf(`{"restaurant_id":%q,"lat":12.97,"lng":77.59,"location":{"lat":13.0,"lng":77.59}}`, a.restaurantID)},
		{"lat out of range", fmt.Sprintf(`{"restaurant_id":%q,"lat":91,"lng":77.59}`, a.restaurantID)},
		{"lng out of range", fmt.Sprintf(`{"restaurant_id":%q,"lat":12.97,"lng":-181}`, a.restaurantID)},
		{"item qty zero", fmt.Sprintf(`{"restaurant_id":%q,"lat":12.97,"lng":77.59,"items":[{"qty":0,"price":10}]}`, a.restaurantID)},
		{"item negative price", fmt.Sprintf(`{"restaurant_id":%q,"lat":12.97,"lng":77.59,"items":[{"qty":1,"price":-5}]}`, a.restaurantID)},
		{"negative total", fmt.Sprintf(`{"restaurant_id":%q,"lat":12.97,"lng":77.59,"total":-10}`, a.restaurantID)},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := postOrder(env.router, a.custToken, "val-"+tc.name, tc.body)
			requireErrorEnvelope(t, rec, http.StatusBadRequest, CodeValidationError)
		})
	}
	if env.countOrders(t) != 0 {
		t.Fatalf("orders count = %d, want 0", env.countOrders(t))
	}
}

func getOrderReq(router http.Handler, token, orderID string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodGet, "/api/orders/"+orderID, nil)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	return rec
}

func TestActorKindFromRole(t *testing.T) {
	cases := []struct {
		role   auth.Role
		want   orders.ActorKind
		wantOK bool
	}{
		{auth.RoleCustomer, orders.ActorCustomer, true},
		{auth.RoleRestaurant, orders.ActorRestaurant, true},
		{auth.RoleRider, orders.ActorRider, true},
		{auth.RoleAdmin, orders.ActorAdmin, true},
		{auth.Role(""), "", false},
		{auth.Role("system"), "", false},
		{auth.Role("support"), "", false},
	}
	for _, tc := range cases {
		got, ok := actorKindFromRole(tc.role)
		if got != tc.want || ok != tc.wantOK {
			t.Errorf("actorKindFromRole(%q) = (%q, %v), want (%q, %v)", tc.role, got, ok, tc.want, tc.wantOK)
		}
	}
}

func TestGetOrder_AuthorizationMatrixAndPayload(t *testing.T) {
	env := newOrderTestEnv(t)
	a := env.seedCity(t, "GetOrderCity")
	ctx := context.Background()

	var (
		otherCustID string
		otherRestID string
		riderID     string
		otherRidID  string
	)
	if err := env.pool.QueryRow(ctx, `INSERT INTO customers (city_id, name) VALUES ($1, 'other-cust') RETURNING id`, a.cityID).Scan(&otherCustID); err != nil {
		t.Fatalf("seed other customer: %v", err)
	}
	if err := env.pool.QueryRow(ctx, `INSERT INTO restaurants (city_id, name, lat, lng) VALUES ($1, 'other-rest', 12.98, 77.60) RETURNING id`, a.cityID).Scan(&otherRestID); err != nil {
		t.Fatalf("seed other restaurant: %v", err)
	}
	if err := env.pool.QueryRow(ctx, `INSERT INTO riders (city_id, capacity, is_online) VALUES ($1, 2, true) RETURNING id`, a.cityID).Scan(&riderID); err != nil {
		t.Fatalf("seed rider: %v", err)
	}
	if err := env.pool.QueryRow(ctx, `INSERT INTO riders (city_id, capacity, is_online) VALUES ($1, 2, true) RETURNING id`, a.cityID).Scan(&otherRidID); err != nil {
		t.Fatalf("seed other rider: %v", err)
	}

	restTok := issueTestToken(t, env.auth, a.restaurantID, auth.RoleRestaurant, a.cityID)
	otherCustTok := issueTestToken(t, env.auth, otherCustID, auth.RoleCustomer, a.cityID)
	otherRestTok := issueTestToken(t, env.auth, otherRestID, auth.RoleRestaurant, a.cityID)
	riderTok := issueTestToken(t, env.auth, riderID, auth.RoleRider, a.cityID)
	otherRiderTok := issueTestToken(t, env.auth, otherRidID, auth.RoleRider, a.cityID)
	adminTok := issueTestToken(t, env.auth, auth.AdminSubjectID, auth.RoleAdmin, "")

	// Create an order via HTTP.
	createBody := fmt.Sprintf(`{"restaurant_id":%q,"lat":12.97,"lng":77.59,"total":250.5}`, a.restaurantID)
	createRec := postOrder(env.router, a.custToken, "get-order-1", createBody)
	if createRec.Code != http.StatusCreated {
		t.Fatalf("create order status = %d, want 201; body=%s", createRec.Code, createRec.Body.String())
	}
	orderID := decodeOrderBody(t, createRec)["id"].(string)

	// Unassigned order: customer, restaurant, admin -> 200 without rider_id or internal fields.
	for _, tc := range []struct {
		name  string
		token string
	}{
		{"owner customer unassigned", a.custToken},
		{"owner restaurant unassigned", restTok},
		{"admin unassigned", adminTok},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := getOrderReq(env.router, tc.token, orderID)
			if rec.Code != http.StatusOK {
				t.Fatalf("status = %d, want 200; body=%s", rec.Code, rec.Body.String())
			}
			body := decodeOrderBody(t, rec)
			if body["id"] != orderID || body["status"] != "PLACED" || body["total"] != 250.5 || body["idempotency_key"] != "get-order-1" {
				t.Fatalf("unexpected order payload: %#v", body)
			}
			if _, ok := body["rider_id"]; ok {
				t.Fatalf("rider_id present on unassigned order: %#v", body)
			}
			if _, ok := body["active_assignment_id"]; ok {
				t.Fatalf("internal active_assignment_id leaked: %#v", body)
			}
			if _, ok := body["fencing_token"]; ok {
				t.Fatalf("internal fencing_token leaked: %#v", body)
			}
		})
	}

	// Unassigned rider gets 403.
	t.Run("unassigned rider forbidden", func(t *testing.T) {
		rec := getOrderReq(env.router, riderTok, orderID)
		requireErrorEnvelope(t, rec, http.StatusForbidden, CodeForbidden)
	})

	// Attach an ACTIVE assignment for riderID.
	var assignmentID string
	if err := env.pool.QueryRow(ctx, `
		INSERT INTO assignments (order_id, rider_id, fencing_token, status, lease_expires_at)
		VALUES ($1, $2, 1, 'ACTIVE', now() + interval '5 minutes')
		RETURNING id`, orderID, riderID).Scan(&assignmentID); err != nil {
		t.Fatalf("insert active assignment: %v", err)
	}
	if _, err := env.pool.Exec(ctx, `UPDATE orders SET active_assignment_id = $1, fencing_token = 1 WHERE id = $2`, assignmentID, orderID); err != nil {
		t.Fatalf("link active_assignment_id: %v", err)
	}

	// All four authorized callers get 200 with rider_id set.
	for _, tc := range []struct {
		name  string
		token string
	}{
		{"owner customer assigned", a.custToken},
		{"owner restaurant assigned", restTok},
		{"assigned rider", riderTok},
		{"admin assigned", adminTok},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := getOrderReq(env.router, tc.token, orderID)
			if rec.Code != http.StatusOK {
				t.Fatalf("status = %d, want 200; body=%s", rec.Code, rec.Body.String())
			}
			body := decodeOrderBody(t, rec)
			if body["rider_id"] != riderID {
				t.Fatalf("rider_id = %v, want %s", body["rider_id"], riderID)
			}
			if _, ok := body["active_assignment_id"]; ok {
				t.Fatalf("internal active_assignment_id leaked: %#v", body)
			}
			if _, ok := body["fencing_token"]; ok {
				t.Fatalf("internal fencing_token leaked: %#v", body)
			}
		})
	}

	// Unauthorized callers get 403.
	for _, tc := range []struct {
		name  string
		token string
	}{
		{"other customer", otherCustTok},
		{"other restaurant", otherRestTok},
		{"other rider", otherRiderTok},
	} {
		t.Run("forbidden/"+tc.name, func(t *testing.T) {
			rec := getOrderReq(env.router, tc.token, orderID)
			requireErrorEnvelope(t, rec, http.StatusForbidden, CodeForbidden)
		})
	}

	// Revoked assignment revokes rider read access.
	if _, err := env.pool.Exec(ctx, `UPDATE assignments SET status = 'REVOKED' WHERE id = $1`, assignmentID); err != nil {
		t.Fatalf("revoke assignment: %v", err)
	}
	t.Run("revoked rider forbidden", func(t *testing.T) {
		rec := getOrderReq(env.router, riderTok, orderID)
		requireErrorEnvelope(t, rec, http.StatusForbidden, CodeForbidden)
	})

	// Completed assignment revokes rider read access (explicit T14 decision).
	if _, err := env.pool.Exec(ctx, `UPDATE assignments SET status = 'COMPLETED' WHERE id = $1`, assignmentID); err != nil {
		t.Fatalf("complete assignment: %v", err)
	}
	t.Run("completed rider forbidden (T14 decision)", func(t *testing.T) {
		rec := getOrderReq(env.router, riderTok, orderID)
		requireErrorEnvelope(t, rec, http.StatusForbidden, CodeForbidden)
	})

	// Failure cases: 401, 404, 400.
	t.Run("missing token returns 401", func(t *testing.T) {
		rec := getOrderReq(env.router, "", orderID)
		requireErrorEnvelope(t, rec, http.StatusUnauthorized, CodeUnauthorized)
	})
	t.Run("non-UUID principal sub returns 401", func(t *testing.T) {
		badTok := issueTestToken(t, env.auth, "not-a-uuid", auth.RoleCustomer, a.cityID)
		rec := getOrderReq(env.router, badTok, orderID)
		requireErrorEnvelope(t, rec, http.StatusUnauthorized, CodeUnauthorized)
	})
	t.Run("unknown order uuid returns 404", func(t *testing.T) {
		rec := getOrderReq(env.router, adminTok, "99999999-9999-4999-8999-999999999999")
		requireErrorEnvelope(t, rec, http.StatusNotFound, CodeNotFound)
	})
	t.Run("malformed order id returns 400", func(t *testing.T) {
		rec := getOrderReq(env.router, adminTok, "not-a-uuid")
		requireErrorEnvelope(t, rec, http.StatusBadRequest, CodeValidationError)
	})
	t.Run("unknown role in context fails closed with 403", func(t *testing.T) {
		h := &ordersHandler{svc: orders.NewService(orders.NewStore(env.pool))}
		req := httptest.NewRequest(http.MethodGet, "/api/orders/"+orderID, nil)
		req.SetPathValue("id", orderID)
		req = req.WithContext(auth.WithPrincipal(req.Context(), auth.Principal{
			ID:     a.customerID,
			Role:   auth.Role("unknown"),
			CityID: a.cityID,
		}))
		rec := httptest.NewRecorder()
		h.get(rec, req)
		requireErrorEnvelope(t, rec, http.StatusForbidden, CodeForbidden)
	})
}

func postOrderStatus(router http.Handler, token, orderID, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, "/api/orders/"+orderID+"/status", bytes.NewBufferString(body))
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	return rec
}

func streamTailID(t *testing.T, rdb *goredis.Client) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	tail, err := rdb.XRevRangeN(ctx, redis.DispatchReadyStream, "+", "-", 1).Result()
	if err != nil {
		t.Fatalf("read dispatch stream tail: %v", err)
	}
	if len(tail) == 1 {
		return tail[0].ID
	}
	return "0-0"
}

func readJobsForOrder(t *testing.T, rdb *goredis.Client, startID, orderID string) []goredis.XMessage {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	msgs, err := rdb.XRead(ctx, &goredis.XReadArgs{
		Streams: []string{redis.DispatchReadyStream, startID},
		Count:   100,
		Block:   -1,
	}).Result()
	if err != nil {
		if err == goredis.Nil {
			return nil
		}
		t.Fatalf("XRead dispatch stream: %v", err)
	}
	var out []goredis.XMessage
	for _, s := range msgs {
		for _, m := range s.Messages {
			if m.Values["order_id"] == orderID {
				out = append(out, m)
			}
		}
	}
	if len(out) > 0 {
		t.Cleanup(func() {
			cleanCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			ids := make([]string, len(out))
			for i, m := range out {
				ids[i] = m.ID
			}
			_ = rdb.XDel(cleanCtx, redis.DispatchReadyStream, ids...).Err()
		})
	}
	return out
}

type failingEnqueuer struct {
	called        atomic.Int32
	err           error
	beforeEnqueue func(context.Context, string, string) error
}

func (f *failingEnqueuer) EnqueueReady(ctx context.Context, orderID, cityID string) error {
	f.called.Add(1)
	if f.beforeEnqueue != nil {
		if err := f.beforeEnqueue(ctx, orderID, cityID); err != nil {
			return err
		}
	}
	return f.err
}

func TestUpdateOrderStatus_ReadySuccess(t *testing.T) {
	env := newOrderTestEnv(t)
	a := env.seedCity(t, "ReadySuccessCity")
	restTok := issueTestToken(t, env.auth, a.restaurantID, auth.RoleRestaurant, a.cityID)

	createRec := postOrder(env.router, a.custToken, "ready-ok-1", fmt.Sprintf(`{"restaurant_id":%q,"lat":12.97,"lng":77.59,"total":199.5}`, a.restaurantID))
	if createRec.Code != http.StatusCreated {
		t.Fatalf("create order status = %d, want 201; body=%s", createRec.Code, createRec.Body.String())
	}
	orderID := decodeOrderBody(t, createRec)["id"].(string)

	// Simulate payment webhook moving PLACED -> ACCEPTED.
	if _, err := env.pool.Exec(context.Background(), `UPDATE orders SET status = 'ACCEPTED', accepted_at = now() WHERE id = $1`, orderID); err != nil {
		t.Fatalf("mark order ACCEPTED: %v", err)
	}

	startID := streamTailID(t, env.redis)
	rec := postOrderStatus(env.router, restTok, orderID, `{"status":"READY","ignored_field":true}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("READY status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	body := decodeOrderBody(t, rec)
	if body["id"] != orderID || body["status"] != "READY" || body["total"] != 199.5 || body["idempotency_key"] != "ready-ok-1" {
		t.Fatalf("unexpected READY order JSON: %#v", body)
	}
	if body["ready_at"] == nil || body["ready_at"] == "" {
		t.Fatalf("ready_at missing from response: %#v", body)
	}

	var attempt int
	var lastEnqueued *time.Time
	if err := env.pool.QueryRow(context.Background(), `SELECT attempt, last_enqueued_at FROM dispatch_state WHERE order_id = $1`, orderID).Scan(&attempt, &lastEnqueued); err != nil {
		t.Fatalf("query dispatch_state: %v", err)
	}
	if attempt != 0 || lastEnqueued != nil {
		t.Fatalf("dispatch_state = (attempt=%d, last_enqueued_at=%v), want (0, nil)", attempt, lastEnqueued)
	}

	jobs := readJobsForOrder(t, env.redis, startID, orderID)
	if len(jobs) != 1 {
		t.Fatalf("dispatch:ready jobs for %s = %d, want 1", orderID, len(jobs))
	}
	if jobs[0].Values["city_id"] != a.cityID {
		t.Fatalf("job city_id = %v, want %q", jobs[0].Values["city_id"], a.cityID)
	}
}

func TestUpdateOrderStatus_EnqueueFailureStillReturns200(t *testing.T) {
	env := newOrderTestEnv(t)
	a := env.seedCity(t, "ReadyEnqFailCity")
	restTok := issueTestToken(t, env.auth, a.restaurantID, auth.RoleRestaurant, a.cityID)

	createRec := postOrder(env.router, a.custToken, "ready-enq-fail", fmt.Sprintf(`{"restaurant_id":%q,"lat":12.97,"lng":77.59,"total":50}`, a.restaurantID))
	if createRec.Code != http.StatusCreated {
		t.Fatalf("create order status = %d, want 201", createRec.Code)
	}
	orderID := decodeOrderBody(t, createRec)["id"].(string)
	if _, err := env.pool.Exec(context.Background(), `UPDATE orders SET status = 'ACCEPTED', accepted_at = now() WHERE id = $1`, orderID); err != nil {
		t.Fatalf("mark order ACCEPTED: %v", err)
	}

	observedCommittedState := false
	failEnq := &failingEnqueuer{
		err: fmt.Errorf("redis unavailable"),
		beforeEnqueue: func(ctx context.Context, gotOrderID, gotCityID string) error {
			if gotOrderID != orderID || gotCityID != a.cityID {
				return fmt.Errorf("enqueue received (%q, %q), want (%q, %q)", gotOrderID, gotCityID, orderID, a.cityID)
			}
			var status string
			var dispatchStateCount int
			if err := env.pool.QueryRow(ctx, `
				SELECT o.status, count(ds.order_id)
				FROM orders o LEFT JOIN dispatch_state ds ON ds.order_id = o.id
				WHERE o.id = $1 GROUP BY o.status`, orderID).Scan(&status, &dispatchStateCount); err != nil {
				return fmt.Errorf("read committed READY state before enqueue: %w", err)
			}
			if status != "READY" || dispatchStateCount != 1 {
				return fmt.Errorf("state before enqueue = (%s, %d dispatch rows), want (READY, 1)", status, dispatchStateCount)
			}
			observedCommittedState = true
			return nil
		},
	}
	router := NewRouter(env.auth)
	router.RegisterOrders(orders.NewService(orders.NewStore(env.pool)), failEnq)

	rec := postOrderStatus(router, restTok, orderID, `{"status":"READY"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 after committed READY with failed XADD; body=%s", rec.Code, rec.Body.String())
	}
	if failEnq.called.Load() != 1 {
		t.Fatalf("EnqueueReady calls = %d, want 1", failEnq.called.Load())
	}
	if !observedCommittedState {
		t.Fatal("enqueue was not called after the READY status and dispatch_state were committed")
	}
	if body := decodeOrderBody(t, rec); body["status"] != "READY" {
		t.Fatalf("response status = %v, want READY", body["status"])
	}
	var dsCount int
	if err := env.pool.QueryRow(context.Background(), `SELECT count(*) FROM dispatch_state WHERE order_id = $1`, orderID).Scan(&dsCount); err != nil {
		t.Fatalf("count dispatch_state: %v", err)
	}
	if dsCount != 1 {
		t.Fatalf("dispatch_state count = %d, want 1", dsCount)
	}
}

func TestUpdateOrderStatus_AuthAndTransitionFailures(t *testing.T) {
	env := newOrderTestEnv(t)
	a := env.seedCity(t, "ReadyFailCity")
	ctx := context.Background()

	var (
		otherRestID string
		riderID     string
	)
	if err := env.pool.QueryRow(ctx, `INSERT INTO restaurants (city_id, name, lat, lng) VALUES ($1, 'other-rest', 12.98, 77.60) RETURNING id`, a.cityID).Scan(&otherRestID); err != nil {
		t.Fatalf("seed other restaurant: %v", err)
	}
	if err := env.pool.QueryRow(ctx, `INSERT INTO riders (city_id, capacity, is_online) VALUES ($1, 2, true) RETURNING id`, a.cityID).Scan(&riderID); err != nil {
		t.Fatalf("seed rider: %v", err)
	}

	restTok := issueTestToken(t, env.auth, a.restaurantID, auth.RoleRestaurant, a.cityID)
	otherRestTok := issueTestToken(t, env.auth, otherRestID, auth.RoleRestaurant, a.cityID)
	riderTok := issueTestToken(t, env.auth, riderID, auth.RoleRider, a.cityID)
	adminTok := issueTestToken(t, env.auth, auth.AdminSubjectID, auth.RoleAdmin, "")

	newOrderWithStatus := func(key, status string) string {
		rec := postOrder(env.router, a.custToken, key, fmt.Sprintf(`{"restaurant_id":%q,"lat":12.97,"lng":77.59,"total":100}`, a.restaurantID))
		if rec.Code != http.StatusCreated {
			t.Fatalf("create order (%s) status = %d, want 201", key, rec.Code)
		}
		id := decodeOrderBody(t, rec)["id"].(string)
		if status != "PLACED" {
			if _, err := env.pool.Exec(ctx, `UPDATE orders SET status = $1 WHERE id = $2`, status, id); err != nil {
				t.Fatalf("set order %s status=%s: %v", id, status, err)
			}
		}
		return id
	}

	assertNoDS := func(t *testing.T, orderID string) {
		t.Helper()
		var n int
		if err := env.pool.QueryRow(ctx, `SELECT count(*) FROM dispatch_state WHERE order_id = $1`, orderID).Scan(&n); err != nil {
			t.Fatalf("count dispatch_state: %v", err)
		}
		if n != 0 {
			t.Fatalf("dispatch_state count for %s = %d, want 0", orderID, n)
		}
	}

	acceptedID := newOrderWithStatus("rf-acc", "ACCEPTED")
	placedID := newOrderWithStatus("rf-placed", "PLACED")
	startID := streamTailID(t, env.redis)

	t.Run("missing bearer token returns 401", func(t *testing.T) {
		rec := postOrderStatus(env.router, "", acceptedID, `{"status":"READY"}`)
		requireErrorEnvelope(t, rec, http.StatusUnauthorized, CodeUnauthorized)
	})

	t.Run("non-UUID principal sub returns 401", func(t *testing.T) {
		badTok := issueTestToken(t, env.auth, "not-a-uuid", auth.RoleRestaurant, a.cityID)
		rec := postOrderStatus(env.router, badTok, acceptedID, `{"status":"READY"}`)
		requireErrorEnvelope(t, rec, http.StatusUnauthorized, CodeUnauthorized)
	})

	t.Run("unknown role in context fails closed with 403", func(t *testing.T) {
		h := &ordersHandler{svc: orders.NewService(orders.NewStore(env.pool))}
		req := httptest.NewRequest(http.MethodPost, "/api/orders/"+acceptedID+"/status", bytes.NewBufferString(`{"status":"READY"}`))
		req.SetPathValue("id", acceptedID)
		req = req.WithContext(auth.WithPrincipal(req.Context(), auth.Principal{
			ID:     a.restaurantID,
			Role:   auth.Role("unknown"),
			CityID: a.cityID,
		}))
		rec := httptest.NewRecorder()
		h.updateStatus(rec, req)
		requireErrorEnvelope(t, rec, http.StatusForbidden, CodeForbidden)
	})

	for _, tc := range []struct {
		name    string
		token   string
		orderID string
	}{
		{"customer cannot mark READY", a.custToken, acceptedID},
		{"rider cannot mark READY", riderTok, acceptedID},
		{"admin cannot mark READY", adminTok, acceptedID},
		{"other restaurant on ACCEPTED", otherRestTok, acceptedID},
		{"other restaurant on PLACED", otherRestTok, placedID},
	} {
		t.Run("forbidden/"+tc.name, func(t *testing.T) {
			rec := postOrderStatus(env.router, tc.token, tc.orderID, `{"status":"READY"}`)
			requireErrorEnvelope(t, rec, http.StatusForbidden, CodeForbidden)
			assertNoDS(t, tc.orderID)
			if jobs := readJobsForOrder(t, env.redis, startID, tc.orderID); len(jobs) != 0 {
				t.Fatalf("unexpected stream job enqueued for %s: %d", tc.orderID, len(jobs))
			}
		})
	}

	for _, status := range []string{"PLACED", "READY", "PICKED_UP", "DELIVERED", "CANCELLED"} {
		t.Run("illegal source status/"+status, func(t *testing.T) {
			id := newOrderWithStatus("rf-src-"+status, status)
			rec := postOrderStatus(env.router, restTok, id, `{"status":"READY"}`)
			requireErrorEnvelope(t, rec, http.StatusConflict, CodeIllegalTransition)
			assertNoDS(t, id)
			if jobs := readJobsForOrder(t, env.redis, startID, id); len(jobs) != 0 {
				t.Fatalf("unexpected stream job enqueued for %s: %d", id, len(jobs))
			}
		})
	}

	for _, target := range []string{"PLACED", "ACCEPTED"} {
		t.Run("unsupported target status/"+target, func(t *testing.T) {
			rec := postOrderStatus(env.router, restTok, acceptedID, fmt.Sprintf(`{"status":%q}`, target))
			requireErrorEnvelope(t, rec, http.StatusConflict, CodeIllegalTransition)
			assertNoDS(t, acceptedID)
			if jobs := readJobsForOrder(t, env.redis, startID, acceptedID); len(jobs) != 0 {
				t.Fatalf("unexpected stream job enqueued for %s: %d", acceptedID, len(jobs))
			}
		})
	}

	// T16 implemented CANCELLED/CANCEL: restaurant and rider callers are now
	// rejected with 403 FORBIDDEN (matching READY and PICKED_UP/DELIVERED guards).
	for _, target := range []string{"CANCELLED", "CANCEL"} {
		for _, tc := range []struct {
			name  string
			token string
		}{
			{"restaurant", restTok},
			{"rider", riderTok},
		} {
			t.Run("forbidden/"+target+"/"+tc.name, func(t *testing.T) {
				rec := postOrderStatus(env.router, tc.token, acceptedID, fmt.Sprintf(`{"status":%q}`, target))
				requireErrorEnvelope(t, rec, http.StatusForbidden, CodeForbidden)
				assertNoDS(t, acceptedID)
				if jobs := readJobsForOrder(t, env.redis, startID, acceptedID); len(jobs) != 0 {
					t.Fatalf("unexpected stream job enqueued for %s: %d", acceptedID, len(jobs))
				}
			})
		}
	}

	for _, target := range []string{"PICKED_UP", "DELIVERED"} {
		for _, tc := range []struct {
			name  string
			token string
		}{
			{"customer", a.custToken},
			{"restaurant", restTok},
			{"admin", adminTok},
		} {
			t.Run("forbidden/"+target+"/"+tc.name, func(t *testing.T) {
				rec := postOrderStatus(env.router, tc.token, acceptedID, fmt.Sprintf(`{"status":%q}`, target))
				requireErrorEnvelope(t, rec, http.StatusForbidden, CodeForbidden)
			})
		}
	}

	t.Run("unknown order UUID returns 404", func(t *testing.T) {
		rec := postOrderStatus(env.router, restTok, "99999999-9999-4999-8999-999999999999", `{"status":"READY"}`)
		requireErrorEnvelope(t, rec, http.StatusNotFound, CodeNotFound)
	})

	t.Run("malformed order ID returns 400", func(t *testing.T) {
		rec := postOrderStatus(env.router, restTok, "not-a-uuid", `{"status":"READY"}`)
		requireErrorEnvelope(t, rec, http.StatusBadRequest, CodeValidationError)
	})

	for _, tc := range []struct {
		name string
		body string
	}{
		{"empty body", ``},
		{"malformed json", `{`},
		{"json array", `[]`},
		{"trailing json", `{"status":"READY"} {}`},
		{"missing status", `{}`},
		{"blank status", `{"status":"   "}`},
		{"unknown status", `{"status":"BOGUS"}`},
		{"lowercase status", `{"status":"ready"}`},
	} {
		t.Run("validation/"+tc.name, func(t *testing.T) {
			rec := postOrderStatus(env.router, restTok, acceptedID, tc.body)
			requireErrorEnvelope(t, rec, http.StatusBadRequest, CodeValidationError)
		})
	}
}

func seedRiderWithCapacity(t *testing.T, env orderTestEnv, cityID string, capacity int) (string, string) {
	t.Helper()
	var riderID string
	if err := env.pool.QueryRow(context.Background(), `
INSERT INTO riders (city_id, capacity, is_online) VALUES ($1, $2, true) RETURNING id`,
		cityID, capacity).Scan(&riderID); err != nil {
		t.Fatalf("seed rider (cap=%d): %v", capacity, err)
	}
	return riderID, issueTestToken(t, env.auth, riderID, auth.RoleRider, cityID)
}

func createOfferAndAccept(t *testing.T, env orderTestEnv, orderID, cityID, riderID, riderTok string) string {
	t.Helper()
	offerStore := dispatch.NewOfferStore(env.pool)
	offerSvc := dispatch.NewOfferService(offerStore)
	env.router.RegisterOffers(offerSvc)
	offer, err := offerStore.CreateOffer(context.Background(), dispatch.CreateOfferParams{
		OrderID:        orderID,
		ExpectedCityID: cityID,
		RiderID:        riderID,
		OfferTTL:       30 * time.Second,
	})
	if err != nil {
		t.Fatalf("CreateOffer: %v", err)
	}
	rec := postAcceptOffer(env.router, riderTok, riderID, offer.ID)
	if rec.Code != http.StatusOK {
		t.Fatalf("accept offer status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	var aid string
	if err := env.pool.QueryRow(context.Background(), `SELECT active_assignment_id FROM orders WHERE id = $1`, orderID).Scan(&aid); err != nil {
		t.Fatalf("query active_assignment_id: %v", err)
	}
	return aid
}

func TestUpdateOrderStatus_RiderPickupAndDeliverLifecycle(t *testing.T) {
	env := newOrderTestEnv(t)
	a := env.seedCity(t, "RiderHTTPLifeCity")
	restTok := issueTestToken(t, env.auth, a.restaurantID, auth.RoleRestaurant, a.cityID)
	adminTok := issueTestToken(t, env.auth, auth.AdminSubjectID, auth.RoleAdmin, "")
	riderID, riderTok := seedRiderWithCapacity(t, env, a.cityID, 1)
	ctx := context.Background()

	// Create order 1 -> ACCEPTED -> READY -> offer -> accept.
	createRec := postOrder(env.router, a.custToken, "rider-life-1", fmt.Sprintf(`{"restaurant_id":%q,"lat":12.97,"lng":77.59,"total":145.5}`, a.restaurantID))
	if createRec.Code != http.StatusCreated {
		t.Fatalf("create order status = %d, want 201", createRec.Code)
	}
	order1ID := decodeOrderBody(t, createRec)["id"].(string)
	if _, err := env.pool.Exec(ctx, `UPDATE orders SET status = 'ACCEPTED', accepted_at = now() WHERE id = $1`, order1ID); err != nil {
		t.Fatalf("accept order1: %v", err)
	}
	if rec := postOrderStatus(env.router, restTok, order1ID, `{"status":"READY"}`); rec.Code != http.StatusOK {
		t.Fatalf("READY order1 status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}

	offerStore := dispatch.NewOfferStore(env.pool)
	offerSvc := dispatch.NewOfferService(offerStore)
	env.router.RegisterOffers(offerSvc)
	offer1, err := offerStore.CreateOffer(ctx, dispatch.CreateOfferParams{
		OrderID:        order1ID,
		ExpectedCityID: a.cityID,
		RiderID:        riderID,
		OfferTTL:       30 * time.Second,
	})
	if err != nil {
		t.Fatalf("CreateOffer order1: %v", err)
	}
	if rec := postAcceptOffer(env.router, riderTok, riderID, offer1.ID); rec.Code != http.StatusOK {
		t.Fatalf("accept offer1 status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}

	var aid1 string
	if err := env.pool.QueryRow(ctx, `SELECT active_assignment_id FROM orders WHERE id = $1`, order1ID).Scan(&aid1); err != nil {
		t.Fatalf("query active_assignment_id: %v", err)
	}

	// While order 1 is ACTIVE, capacity-1 rider cannot receive order 2.
	order2ID := seedReadyOrderSQL(t, env, a, "rider-life-2")
	if _, err := offerStore.CreateOffer(ctx, dispatch.CreateOfferParams{
		OrderID:        order2ID,
		ExpectedCityID: a.cityID,
		RiderID:        riderID,
		OfferTTL:       30 * time.Second,
	}); err == nil {
		t.Fatal("expected capacity-1 rider to be rejected for order2 while order1 is ACTIVE")
	}

	startID := streamTailID(t, env.redis)

	// Uppercase UUIDs in rider JWT are normalized to lowercase in response.
	upperRiderTok := issueTestToken(t, env.auth, strings.ToUpper(riderID), auth.RoleRider, strings.ToUpper(a.cityID))
	puRec := postOrderStatus(env.router, upperRiderTok, order1ID, `{"status":"PICKED_UP","extra":"ignored"}`)
	if puRec.Code != http.StatusOK {
		t.Fatalf("PICKED_UP status = %d, want 200; body=%s", puRec.Code, puRec.Body.String())
	}
	puBody := decodeOrderBody(t, puRec)
	if puBody["status"] != "PICKED_UP" || puBody["rider_id"] != riderID || puBody["picked_up_at"] == nil || puBody["delivered_at"] != nil {
		t.Fatalf("unexpected PICKED_UP body: %#v", puBody)
	}
	if _, ok := puBody["fencing_token"]; ok {
		t.Fatalf("internal fencing_token leaked: %#v", puBody)
	}

	// Duplicate PICKED_UP returns 409 ILLEGAL_TRANSITION.
	dupPU := postOrderStatus(env.router, riderTok, order1ID, `{"status":"PICKED_UP"}`)
	requireErrorEnvelope(t, dupPU, http.StatusConflict, CodeIllegalTransition)

	// Rider can still read the order while PICKED_UP.
	if rec := getOrderReq(env.router, riderTok, order1ID); rec.Code != http.StatusOK {
		t.Fatalf("GET order while PICKED_UP status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}

	// DELIVERED transitions order and completes assignment atomically.
	delRec := postOrderStatus(env.router, riderTok, order1ID, `{"status":"DELIVERED"}`)
	if delRec.Code != http.StatusOK {
		t.Fatalf("DELIVERED status = %d, want 200; body=%s", delRec.Code, delRec.Body.String())
	}
	delBody := decodeOrderBody(t, delRec)
	if delBody["status"] != "DELIVERED" || delBody["delivered_at"] == nil || delBody["picked_up_at"] == nil {
		t.Fatalf("unexpected DELIVERED body: %#v", delBody)
	}
	if _, ok := delBody["rider_id"]; ok {
		t.Fatalf("rider_id present on DELIVERED response: %#v", delBody)
	}

	// Duplicate DELIVERED returns 409.
	dupDel := postOrderStatus(env.router, riderTok, order1ID, `{"status":"DELIVERED"}`)
	requireErrorEnvelope(t, dupDel, http.StatusConflict, CodeIllegalTransition)

	// Assignment row is COMPLETED with ended_at set, and active_assignment_id remains linked.
	var assignStatus string
	var endedAt *time.Time
	if err := env.pool.QueryRow(ctx, `SELECT status, ended_at FROM assignments WHERE id = $1`, aid1).Scan(&assignStatus, &endedAt); err != nil {
		t.Fatalf("query assignment: %v", err)
	}
	if assignStatus != "COMPLETED" || endedAt == nil {
		t.Fatalf("assignment = (%s, %v), want (COMPLETED, non-nil)", assignStatus, endedAt)
	}
	var linkedAID string
	if err := env.pool.QueryRow(ctx, `SELECT active_assignment_id FROM orders WHERE id = $1`, order1ID).Scan(&linkedAID); err != nil {
		t.Fatalf("query order active_assignment_id: %v", err)
	}
	if linkedAID != aid1 {
		t.Fatalf("active_assignment_id = %s, want %s", linkedAID, aid1)
	}

	// Post-DELIVERED read policy (T14 explicit decision): rider gets 403, others get 200 without rider_id.
	requireErrorEnvelope(t, getOrderReq(env.router, riderTok, order1ID), http.StatusForbidden, CodeForbidden)
	for _, tc := range []struct {
		name  string
		token string
	}{
		{"customer", a.custToken},
		{"restaurant", restTok},
		{"admin", adminTok},
	} {
		rec := getOrderReq(env.router, tc.token, order1ID)
		if rec.Code != http.StatusOK {
			t.Fatalf("%s GET delivered order status = %d, want 200; body=%s", tc.name, rec.Code, rec.Body.String())
		}
		body := decodeOrderBody(t, rec)
		if body["status"] != "DELIVERED" {
			t.Fatalf("%s GET delivered order status field = %v, want DELIVERED", tc.name, body["status"])
		}
		if _, ok := body["rider_id"]; ok {
			t.Fatalf("%s GET delivered order leaked rider_id: %#v", tc.name, body)
		}
	}

	// T14 must not enqueue dispatch jobs or write Redis tracking sets (T20).
	if jobs := readJobsForOrder(t, env.redis, startID, order1ID); len(jobs) != 0 {
		t.Fatalf("unexpected dispatch:ready jobs after rider transitions: %d", len(jobs))
	}
	if members, err := env.redis.SMembers(ctx, redis.OrdersOfRiderKey(riderID)).Result(); err != nil {
		t.Fatalf("SMembers orders_of: %v", err)
	} else if len(members) != 0 {
		t.Fatalf("unexpected orders_of entries written in T14: %v", members)
	}
	if exists, err := env.redis.Exists(ctx, redis.OrderGeoKey(order1ID)).Result(); err != nil {
		t.Fatalf("Exists ordergeo: %v", err)
	} else if exists != 0 {
		t.Fatalf("unexpected ordergeo key written in T14 for order %s", order1ID)
	}

	// Capacity-1 rider is now free to receive and accept order 2.
	offer2, err := offerStore.CreateOffer(ctx, dispatch.CreateOfferParams{
		OrderID:        order2ID,
		ExpectedCityID: a.cityID,
		RiderID:        riderID,
		OfferTTL:       30 * time.Second,
	})
	if err != nil {
		t.Fatalf("CreateOffer order2 after DELIVERED: %v", err)
	}
	if rec := postAcceptOffer(env.router, riderTok, riderID, offer2.ID); rec.Code != http.StatusOK {
		t.Fatalf("accept offer2 after DELIVERED status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
}

// R22: A rider sends DELIVERED while the order is READY -> 409; status unchanged.
func TestDelivered_OnlyFromPickedUp(t *testing.T) {
	env := newOrderTestEnv(t)
	a := env.seedCity(t, "R22City")
	riderID, riderTok := seedRiderWithCapacity(t, env, a.cityID, 2)
	orderID := seedReadyOrderSQL(t, env, a, "r22-order")
	aid := createOfferAndAccept(t, env, orderID, a.cityID, riderID, riderTok)

	rec := postOrderStatus(env.router, riderTok, orderID, `{"status":"DELIVERED"}`)
	requireErrorEnvelope(t, rec, http.StatusConflict, CodeIllegalTransition)

	var (
		status       string
		deliveredAt  *time.Time
		assignStatus string
	)
	ctx := context.Background()
	if err := env.pool.QueryRow(ctx, `SELECT status, delivered_at FROM orders WHERE id = $1`, orderID).Scan(&status, &deliveredAt); err != nil {
		t.Fatalf("query order: %v", err)
	}
	if status != "READY" || deliveredAt != nil {
		t.Fatalf("order after R22 = (%s, %v), want (READY, nil)", status, deliveredAt)
	}
	if err := env.pool.QueryRow(ctx, `SELECT status FROM assignments WHERE id = $1`, aid).Scan(&assignStatus); err != nil {
		t.Fatalf("query assignment: %v", err)
	}
	if assignStatus != "ACTIVE" {
		t.Fatalf("assignment status = %s, want ACTIVE", assignStatus)
	}
}

// R35: A rider who is not assigned sends PICKED_UP -> 409; then assigned rider sends PICKED_UP -> 200.
func TestPickup_OnlyAssignedRider(t *testing.T) {
	env := newOrderTestEnv(t)
	a := env.seedCity(t, "R35City")
	rider1ID, rider1Tok := seedRiderWithCapacity(t, env, a.cityID, 2)
	_, rider2Tok := seedRiderWithCapacity(t, env, a.cityID, 2)
	orderID := seedReadyOrderSQL(t, env, a, "r35-order")
	_ = createOfferAndAccept(t, env, orderID, a.cityID, rider1ID, rider1Tok)

	// Unassigned rider gets 409 and order stays READY.
	unassignedRec := postOrderStatus(env.router, rider2Tok, orderID, `{"status":"PICKED_UP"}`)
	requireErrorEnvelope(t, unassignedRec, http.StatusConflict, CodeConflict)

	var status string
	var pickedUpAt *time.Time
	ctx := context.Background()
	if err := env.pool.QueryRow(ctx, `SELECT status, picked_up_at FROM orders WHERE id = $1`, orderID).Scan(&status, &pickedUpAt); err != nil {
		t.Fatalf("query order: %v", err)
	}
	if status != "READY" || pickedUpAt != nil {
		t.Fatalf("order after unassigned pickup = (%s, %v), want (READY, nil)", status, pickedUpAt)
	}

	// Assigned rider succeeds.
	assignedRec := postOrderStatus(env.router, rider1Tok, orderID, `{"status":"PICKED_UP"}`)
	if assignedRec.Code != http.StatusOK {
		t.Fatalf("assigned rider PICKED_UP status = %d, want 200; body=%s", assignedRec.Code, assignedRec.Body.String())
	}
	body := decodeOrderBody(t, assignedRec)
	if body["status"] != "PICKED_UP" || body["rider_id"] != rider1ID {
		t.Fatalf("unexpected PICKED_UP body: %#v", body)
	}
}

func TestUpdateOrderStatus_RiderAuthFenceAndRaces(t *testing.T) {
	env := newOrderTestEnv(t)
	cityA := env.seedCity(t, "RiderAuthCityA")
	cityB := env.seedCity(t, "RiderAuthCityB")
	rider1ID, rider1Tok := seedRiderWithCapacity(t, env, cityA.cityID, 2)
	rider2ID, rider2Tok := seedRiderWithCapacity(t, env, cityA.cityID, 2)
	orderID := seedReadyOrderSQL(t, env, cityA, "rider-auth-1")
	aid1 := createOfferAndAccept(t, env, orderID, cityA.cityID, rider1ID, rider1Tok)
	ctx := context.Background()

	t.Run("missing token returns 401", func(t *testing.T) {
		requireErrorEnvelope(t, postOrderStatus(env.router, "", orderID, `{"status":"PICKED_UP"}`), http.StatusUnauthorized, CodeUnauthorized)
	})
	t.Run("non-UUID city claim returns 401", func(t *testing.T) {
		tok := issueTestToken(t, env.auth, rider1ID, auth.RoleRider, "not-a-city-uuid")
		requireErrorEnvelope(t, postOrderStatus(env.router, tok, orderID, `{"status":"PICKED_UP"}`), http.StatusUnauthorized, CodeUnauthorized)
	})
	t.Run("unknown rider UUID returns 401", func(t *testing.T) {
		tok := issueTestToken(t, env.auth, "88888888-8888-4888-8888-888888888888", auth.RoleRider, cityA.cityID)
		requireErrorEnvelope(t, postOrderStatus(env.router, tok, orderID, `{"status":"PICKED_UP"}`), http.StatusUnauthorized, CodeUnauthorized)
	})
	t.Run("rider token with wrong city claim returns 401", func(t *testing.T) {
		tok := issueTestToken(t, env.auth, rider1ID, auth.RoleRider, cityB.cityID)
		requireErrorEnvelope(t, postOrderStatus(env.router, tok, orderID, `{"status":"PICKED_UP"}`), http.StatusUnauthorized, CodeUnauthorized)
	})
	t.Run("unknown order returns 404", func(t *testing.T) {
		requireErrorEnvelope(t, postOrderStatus(env.router, rider1Tok, "99999999-9999-4999-8999-999999999999", `{"status":"PICKED_UP"}`), http.StatusNotFound, CodeNotFound)
	})
	t.Run("malformed order ID returns 400", func(t *testing.T) {
		requireErrorEnvelope(t, postOrderStatus(env.router, rider1Tok, "bad-id", `{"status":"PICKED_UP"}`), http.StatusBadRequest, CodeValidationError)
	})

	// Simulate lease revocation of rider 1 and reassignment to rider 2.
	if _, err := env.pool.Exec(ctx, `UPDATE assignments SET status = 'REVOKED', ended_at = now() WHERE id = $1`, aid1); err != nil {
		t.Fatalf("revoke aid1: %v", err)
	}
	var aid2 string
	if err := env.pool.QueryRow(ctx, `
INSERT INTO assignments (order_id, rider_id, fencing_token, status, lease_expires_at)
VALUES ($1, $2, 2, 'ACTIVE', now() + interval '5 minutes') RETURNING id`, orderID, rider2ID).Scan(&aid2); err != nil {
		t.Fatalf("insert aid2: %v", err)
	}
	if _, err := env.pool.Exec(ctx, `UPDATE orders SET active_assignment_id = $1, fencing_token = 2 WHERE id = $2`, aid2, orderID); err != nil {
		t.Fatalf("swap active_assignment_id: %v", err)
	}

	t.Run("revoked rider1 cannot pick up or read order", func(t *testing.T) {
		requireErrorEnvelope(t, postOrderStatus(env.router, rider1Tok, orderID, `{"status":"PICKED_UP"}`), http.StatusConflict, CodeConflict)
		requireErrorEnvelope(t, getOrderReq(env.router, rider1Tok, orderID), http.StatusForbidden, CodeForbidden)
	})

	// Concurrent PICKED_UP requests from rider2: exactly one 200, rest 409.
	t.Run("parallel HTTP PICKED_UP and DELIVERED races", func(t *testing.T) {
		const n = 6
		runRace := func(body string) (okCount, conflictCount int) {
			start := make(chan struct{})
			recs := make([]*httptest.ResponseRecorder, n)
			var wg sync.WaitGroup
			for i := 0; i < n; i++ {
				wg.Add(1)
				go func(idx int) {
					defer wg.Done()
					<-start
					recs[idx] = postOrderStatus(env.router, rider2Tok, orderID, body)
				}(i)
			}
			close(start)
			wg.Wait()
			for i, rec := range recs {
				switch rec.Code {
				case http.StatusOK:
					okCount++
				case http.StatusConflict:
					requireErrorEnvelope(t, rec, http.StatusConflict, CodeIllegalTransition)
					conflictCount++
				default:
					t.Fatalf("request %d (%s) status = %d, want 200 or 409; body=%s", i, body, rec.Code, rec.Body.String())
				}
			}
			return okCount, conflictCount
		}

		if ok, conflict := runRace(`{"status":"PICKED_UP"}`); ok != 1 || conflict != n-1 {
			t.Fatalf("PICKED_UP race: ok=%d conflict=%d, want 1 and %d", ok, conflict, n-1)
		}
		if ok, conflict := runRace(`{"status":"DELIVERED"}`); ok != 1 || conflict != n-1 {
			t.Fatalf("DELIVERED race: ok=%d conflict=%d, want 1 and %d", ok, conflict, n-1)
		}

		var assignStatus string
		if err := env.pool.QueryRow(ctx, `SELECT status FROM assignments WHERE id = $1`, aid2).Scan(&assignStatus); err != nil {
			t.Fatalf("query aid2: %v", err)
		}
		if assignStatus != "COMPLETED" {
			t.Fatalf("aid2 status = %s, want COMPLETED", assignStatus)
		}
	})
}

type httpOutboxRow struct {
	RecipientType string
	RecipientID   string
	Type          string
	Payload       map[string]any
}

func readHTTPOutbox(t *testing.T, env orderTestEnv) []httpOutboxRow {
	t.Helper()
	rows, err := env.pool.Query(context.Background(), `
SELECT recipient_type, recipient_id, type, payload::text
FROM notifications_outbox
ORDER BY id ASC`)
	if err != nil {
		t.Fatalf("query notifications_outbox: %v", err)
	}
	defer rows.Close()
	var out []httpOutboxRow
	for rows.Next() {
		var r httpOutboxRow
		var raw string
		if err := rows.Scan(&r.RecipientType, &r.RecipientID, &r.Type, &raw); err != nil {
			t.Fatalf("scan outbox row: %v", err)
		}
		if err := json.Unmarshal([]byte(raw), &r.Payload); err != nil {
			t.Fatalf("unmarshal outbox payload %q: %v", raw, err)
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate outbox rows: %v", err)
	}
	return out
}

// R23: A customer cancels while an offer is pending -> offer is REVOKED
// (ORDER_CANCELLED), later accept gets 409 OFFER_REVOKED, restaurant and refund
// outbox rows exist (no rider row).
func TestCancel_DuringOffer(t *testing.T) {
	env := newOrderTestEnv(t)
	a := env.seedCity(t, "R23City")
	riderID, riderTok := seedRiderWithCapacity(t, env, a.cityID, 2)
	orderID := seedReadyOrderSQL(t, env, a, "r23-order")

	offerStore := dispatch.NewOfferStore(env.pool)
	offerSvc := dispatch.NewOfferService(offerStore)
	env.router.RegisterOffers(offerSvc)
	offer, err := offerStore.CreateOffer(context.Background(), dispatch.CreateOfferParams{
		OrderID:        orderID,
		ExpectedCityID: a.cityID,
		RiderID:        riderID,
		OfferTTL:       30 * time.Second,
	})
	if err != nil {
		t.Fatalf("CreateOffer: %v", err)
	}

	cancelRec := postOrderStatus(env.router, a.custToken, orderID, `{"status":"CANCELLED"}`)
	if cancelRec.Code != http.StatusOK {
		t.Fatalf("cancel status = %d, want 200; body=%s", cancelRec.Code, cancelRec.Body.String())
	}
	body := decodeOrderBody(t, cancelRec)
	if body["id"] != orderID || body["status"] != "CANCELLED" || body["cancel_reason"] != "CUSTOMER_REQUEST" || body["cancelled_at"] == nil {
		t.Fatalf("unexpected cancel response: %#v", body)
	}

	var offerStatus string
	var revokeReason *string
	var endedAt *time.Time
	if err := env.pool.QueryRow(context.Background(), `SELECT status, revoke_reason, ended_at FROM offers WHERE id = $1`, offer.ID).Scan(&offerStatus, &revokeReason, &endedAt); err != nil {
		t.Fatalf("query offer: %v", err)
	}
	if offerStatus != "REVOKED" || revokeReason == nil || *revokeReason != "ORDER_CANCELLED" || endedAt == nil {
		t.Fatalf("offer = (%s, %v, %v), want (REVOKED, ORDER_CANCELLED, non-nil)", offerStatus, revokeReason, endedAt)
	}

	// Later accept gets 409 OFFER_REVOKED.
	acceptRec := postAcceptOffer(env.router, riderTok, riderID, offer.ID)
	requireErrorEnvelope(t, acceptRec, http.StatusConflict, CodeOfferRevoked)

	// Restaurant and refund outbox rows exist; no rider revocation row.
	outbox := readHTTPOutbox(t, env)
	if len(outbox) != 2 {
		t.Fatalf("outbox rows = %d, want 2 (%#v)", len(outbox), outbox)
	}
	if outbox[0].Type != "RESTAURANT_ORDER_CANCELLED" || outbox[0].RecipientID != a.restaurantID {
		t.Fatalf("outbox[0] = %#v, want RESTAURANT_ORDER_CANCELLED", outbox[0])
	}
	if outbox[1].Type != "CUSTOMER_REFUND_REQUESTED" || outbox[1].RecipientID != a.customerID {
		t.Fatalf("outbox[1] = %#v, want CUSTOMER_REFUND_REQUESTED", outbox[1])
	}
}

// R24: A customer cancels a PICKED_UP order -> assignment is REVOKED, rider's
// DELIVERED gets 409, restaurant, refund, and rider outbox rows exist.
func TestCancel_AfterPickup_EvictsRider(t *testing.T) {
	env := newOrderTestEnv(t)
	a := env.seedCity(t, "R24City")
	riderID, riderTok := seedRiderWithCapacity(t, env, a.cityID, 1)
	orderID := seedReadyOrderSQL(t, env, a, "r24-order")
	aid := createOfferAndAccept(t, env, orderID, a.cityID, riderID, riderTok)

	if rec := postOrderStatus(env.router, riderTok, orderID, `{"status":"PICKED_UP"}`); rec.Code != http.StatusOK {
		t.Fatalf("PICKED_UP status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}

	cancelRec := postOrderStatus(env.router, a.custToken, orderID, `{"status":"CANCEL"}`)
	if cancelRec.Code != http.StatusOK {
		t.Fatalf("cancel status = %d, want 200; body=%s", cancelRec.Code, cancelRec.Body.String())
	}
	body := decodeOrderBody(t, cancelRec)
	if body["status"] != "CANCELLED" || body["cancel_reason"] != "CUSTOMER_REQUEST" {
		t.Fatalf("unexpected cancel response: %#v", body)
	}
	if _, ok := body["rider_id"]; ok {
		t.Fatalf("rider_id leaked on cancelled order: %#v", body)
	}

	ctx := context.Background()
	var assignStatus string
	var endedAt *time.Time
	if err := env.pool.QueryRow(ctx, `SELECT status, ended_at FROM assignments WHERE id = $1`, aid).Scan(&assignStatus, &endedAt); err != nil {
		t.Fatalf("query assignment: %v", err)
	}
	if assignStatus != "REVOKED" || endedAt == nil {
		t.Fatalf("assignment = (%s, %v), want (REVOKED, non-nil)", assignStatus, endedAt)
	}
	var activeAID *string
	if err := env.pool.QueryRow(ctx, `SELECT active_assignment_id FROM orders WHERE id = $1`, orderID).Scan(&activeAID); err != nil {
		t.Fatalf("query active_assignment_id: %v", err)
	}
	if activeAID != nil {
		t.Fatalf("active_assignment_id = %v, want nil", *activeAID)
	}

	// Rider's DELIVERED fails with 409 CONFLICT and read fails with 403 FORBIDDEN.
	requireErrorEnvelope(t, postOrderStatus(env.router, riderTok, orderID, `{"status":"DELIVERED"}`), http.StatusConflict, CodeConflict)
	requireErrorEnvelope(t, getOrderReq(env.router, riderTok, orderID), http.StatusForbidden, CodeForbidden)

	// All 3 compensation outbox rows exist.
	outbox := readHTTPOutbox(t, env)
	if len(outbox) != 3 {
		t.Fatalf("outbox rows = %d, want 3 (%#v)", len(outbox), outbox)
	}
	if outbox[0].Type != "RESTAURANT_ORDER_CANCELLED" || outbox[0].RecipientID != a.restaurantID {
		t.Fatalf("outbox[0] = %#v, want RESTAURANT_ORDER_CANCELLED", outbox[0])
	}
	if outbox[1].Type != "CUSTOMER_REFUND_REQUESTED" || outbox[1].RecipientID != a.customerID {
		t.Fatalf("outbox[1] = %#v, want CUSTOMER_REFUND_REQUESTED", outbox[1])
	}
	if outbox[2].Type != "RIDER_ORDER_REVOKED" || outbox[2].RecipientID != riderID {
		t.Fatalf("outbox[2] = %#v, want RIDER_ORDER_REVOKED for %s", outbox[2], riderID)
	}
	if outbox[2].Payload["assignment_id"] != aid || outbox[2].Payload["order_id"] != orderID {
		t.Fatalf("outbox[2] payload = %#v", outbox[2].Payload)
	}

	// Evicted capacity-1 rider is free for a new order.
	order2ID := seedReadyOrderSQL(t, env, a, "r24-order-2")
	offer2, err := dispatch.NewOfferStore(env.pool).CreateOffer(ctx, dispatch.CreateOfferParams{
		OrderID:        order2ID,
		ExpectedCityID: a.cityID,
		RiderID:        riderID,
		OfferTTL:       30 * time.Second,
	})
	if err != nil {
		t.Fatalf("CreateOffer order2 after eviction: %v", err)
	}
	if offer2.OrderID != order2ID {
		t.Fatalf("unexpected offer2: %+v", offer2)
	}
}

// R25: A customer cancels a PLACED order -> CANCELLED, no outbox rows.
func TestCancel_AtPlaced_NoCompensation(t *testing.T) {
	env := newOrderTestEnv(t)
	a := env.seedCity(t, "R25City")

	createRec := postOrder(env.router, a.custToken, "r25-order", fmt.Sprintf(`{"restaurant_id":%q,"lat":12.97,"lng":77.59,"total":85.5}`, a.restaurantID))
	if createRec.Code != http.StatusCreated {
		t.Fatalf("create order status = %d, want 201", createRec.Code)
	}
	orderID := decodeOrderBody(t, createRec)["id"].(string)

	cancelRec := postOrderStatus(env.router, a.custToken, orderID, `{"status":"CANCELLED"}`)
	if cancelRec.Code != http.StatusOK {
		t.Fatalf("cancel status = %d, want 200; body=%s", cancelRec.Code, cancelRec.Body.String())
	}
	body := decodeOrderBody(t, cancelRec)
	if body["status"] != "CANCELLED" || body["cancel_reason"] != "CUSTOMER_REQUEST" || body["cancelled_at"] == nil {
		t.Fatalf("unexpected cancel response: %#v", body)
	}
	if outbox := readHTTPOutbox(t, env); len(outbox) != 0 {
		t.Fatalf("outbox rows = %d, want 0 (%#v)", len(outbox), outbox)
	}

	// Duplicate cancel returns 409 ILLEGAL_TRANSITION.
	requireErrorEnvelope(t, postOrderStatus(env.router, a.custToken, orderID, `{"status":"CANCELLED"}`), http.StatusConflict, CodeIllegalTransition)
}

// R27: READY -> PLACED, restaurant marking unpaid order READY, customer
// cancelling DELIVERED order -> 409 (or 400); status unchanged.
func TestTransitions_Illegal(t *testing.T) {
	env := newOrderTestEnv(t)
	a := env.seedCity(t, "R27City")
	restTok := issueTestToken(t, env.auth, a.restaurantID, auth.RoleRestaurant, a.cityID)
	adminTok := issueTestToken(t, env.auth, auth.AdminSubjectID, auth.RoleAdmin, "")
	ctx := context.Background()

	assertStatus := func(t *testing.T, orderID, want string) {
		t.Helper()
		var got string
		if err := env.pool.QueryRow(ctx, `SELECT status FROM orders WHERE id = $1`, orderID).Scan(&got); err != nil {
			t.Fatalf("query status: %v", err)
		}
		if got != want {
			t.Fatalf("order %s status = %s, want %s", orderID, got, want)
		}
	}

	t.Run("READY to PLACED rejected with 409", func(t *testing.T) {
		orderID := seedReadyOrderSQL(t, env, a, "r27-ready-placed")
		requireErrorEnvelope(t, postOrderStatus(env.router, restTok, orderID, `{"status":"PLACED"}`), http.StatusConflict, CodeIllegalTransition)
		assertStatus(t, orderID, "READY")
	})

	t.Run("restaurant marking unpaid PLACED order READY rejected with 409", func(t *testing.T) {
		rec := postOrder(env.router, a.custToken, "r27-unpaid-ready", fmt.Sprintf(`{"restaurant_id":%q,"lat":12.97,"lng":77.59,"total":50}`, a.restaurantID))
		if rec.Code != http.StatusCreated {
			t.Fatalf("create status = %d, want 201", rec.Code)
		}
		orderID := decodeOrderBody(t, rec)["id"].(string)
		requireErrorEnvelope(t, postOrderStatus(env.router, restTok, orderID, `{"status":"READY"}`), http.StatusConflict, CodeIllegalTransition)
		assertStatus(t, orderID, "PLACED")
	})

	t.Run("customer cancelling DELIVERED order rejected with 409", func(t *testing.T) {
		orderID := seedReadyOrderSQL(t, env, a, "r27-del-cancel")
		if _, err := env.pool.Exec(ctx, `UPDATE orders SET status = 'DELIVERED', delivered_at = now() WHERE id = $1`, orderID); err != nil {
			t.Fatalf("set DELIVERED: %v", err)
		}
		requireErrorEnvelope(t, postOrderStatus(env.router, a.custToken, orderID, `{"status":"CANCELLED"}`), http.StatusConflict, CodeIllegalTransition)
		requireErrorEnvelope(t, postOrderStatus(env.router, adminTok, orderID, `{"status":"CANCELLED"}`), http.StatusConflict, CodeIllegalTransition)
		assertStatus(t, orderID, "DELIVERED")
	})

	if outbox := readHTTPOutbox(t, env); len(outbox) != 0 {
		t.Fatalf("outbox rows after illegal transitions = %d, want 0", len(outbox))
	}
}

// T16 acceptance criterion + admin cancellation + authz matrix.
func TestCancel_AcceptedAndAdminAndAuthFailures(t *testing.T) {
	env := newOrderTestEnv(t)
	a := env.seedCity(t, "CancelHTTPMatrixCity")
	adminTok := issueTestToken(t, env.auth, auth.AdminSubjectID, auth.RoleAdmin, "")
	restTok := issueTestToken(t, env.auth, a.restaurantID, auth.RoleRestaurant, a.cityID)
	_, riderTok := seedRiderWithCapacity(t, env, a.cityID, 2)
	ctx := context.Background()

	var otherCustID string
	if err := env.pool.QueryRow(ctx, `INSERT INTO customers (city_id, name) VALUES ($1, 'other-cust') RETURNING id`, a.cityID).Scan(&otherCustID); err != nil {
		t.Fatalf("seed other customer: %v", err)
	}
	otherCustTok := issueTestToken(t, env.auth, otherCustID, auth.RoleCustomer, a.cityID)

	newOrder := func(key, status string) string {
		rec := postOrder(env.router, a.custToken, key, fmt.Sprintf(`{"restaurant_id":%q,"lat":12.97,"lng":77.59,"total":175.25}`, a.restaurantID))
		if rec.Code != http.StatusCreated {
			t.Fatalf("create order (%s) status = %d, want 201", key, rec.Code)
		}
		id := decodeOrderBody(t, rec)["id"].(string)
		if status != "PLACED" {
			if _, err := env.pool.Exec(ctx, `UPDATE orders SET status = $1, accepted_at = now() WHERE id = $2`, status, id); err != nil {
				t.Fatalf("set status %s: %v", status, err)
			}
		}
		return id
	}

	t.Run("customer cancel at ACCEPTED writes restaurant and refund outbox rows", func(t *testing.T) {
		subEnv := newOrderTestEnv(t)
		sa := subEnv.seedCity(t, "CancelAccSubCity")
		rec := postOrder(subEnv.router, sa.custToken, "acc-cancel-1", fmt.Sprintf(`{"restaurant_id":%q,"lat":12.97,"lng":77.59,"total":175.25}`, sa.restaurantID))
		if rec.Code != http.StatusCreated {
			t.Fatalf("create order status = %d, want 201", rec.Code)
		}
		id := decodeOrderBody(t, rec)["id"].(string)
		if _, err := subEnv.pool.Exec(ctx, `UPDATE orders SET status = 'ACCEPTED', accepted_at = now() WHERE id = $1`, id); err != nil {
			t.Fatalf("set ACCEPTED: %v", err)
		}

		cancelRec := postOrderStatus(subEnv.router, sa.custToken, id, `{"status":"CANCELLED"}`)
		if cancelRec.Code != http.StatusOK {
			t.Fatalf("cancel status = %d, want 200; body=%s", cancelRec.Code, cancelRec.Body.String())
		}
		body := decodeOrderBody(t, cancelRec)
		if body["status"] != "CANCELLED" || body["cancel_reason"] != "CUSTOMER_REQUEST" {
			t.Fatalf("unexpected body: %#v", body)
		}
		outbox := readHTTPOutbox(t, subEnv)
		if len(outbox) != 2 {
			t.Fatalf("outbox rows = %d, want 2 (%#v)", len(outbox), outbox)
		}
		if outbox[0].Type != "RESTAURANT_ORDER_CANCELLED" || outbox[0].RecipientID != sa.restaurantID {
			t.Fatalf("outbox[0] = %#v", outbox[0])
		}
		if outbox[1].Type != "CUSTOMER_REFUND_REQUESTED" || outbox[1].RecipientID != sa.customerID || outbox[1].Payload["amount"] != "175.25" {
			t.Fatalf("outbox[1] = %#v", outbox[1])
		}
	})

	t.Run("admin cancel at ACCEPTED sets ADMIN_REQUEST and writes 2 outbox rows", func(t *testing.T) {
		subEnv := newOrderTestEnv(t)
		sa := subEnv.seedCity(t, "AdminCancelAccCity")
		subAdminTok := issueTestToken(t, subEnv.auth, auth.AdminSubjectID, auth.RoleAdmin, "")
		rec := postOrder(subEnv.router, sa.custToken, "adm-acc-1", fmt.Sprintf(`{"restaurant_id":%q,"lat":12.97,"lng":77.59,"total":200}`, sa.restaurantID))
		if rec.Code != http.StatusCreated {
			t.Fatalf("create status = %d, want 201", rec.Code)
		}
		id := decodeOrderBody(t, rec)["id"].(string)
		if _, err := subEnv.pool.Exec(ctx, `UPDATE orders SET status = 'ACCEPTED', accepted_at = now() WHERE id = $1`, id); err != nil {
			t.Fatalf("set ACCEPTED: %v", err)
		}

		cancelRec := postOrderStatus(subEnv.router, subAdminTok, id, `{"status":"CANCELLED"}`)
		if cancelRec.Code != http.StatusOK {
			t.Fatalf("admin cancel status = %d, want 200; body=%s", cancelRec.Code, cancelRec.Body.String())
		}
		body := decodeOrderBody(t, cancelRec)
		if body["status"] != "CANCELLED" || body["cancel_reason"] != "ADMIN_REQUEST" {
			t.Fatalf("unexpected body: %#v", body)
		}
		outbox := readHTTPOutbox(t, subEnv)
		if len(outbox) != 2 {
			t.Fatalf("outbox rows = %d, want 2", len(outbox))
		}
	})

	placedID := newOrder("auth-placed", "PLACED")
	acceptedID := newOrder("auth-accepted", "ACCEPTED")
	deliveredID := newOrder("auth-delivered", "DELIVERED")

	t.Run("admin cannot cancel PLACED order", func(t *testing.T) {
		requireErrorEnvelope(t, postOrderStatus(env.router, adminTok, placedID, `{"status":"CANCELLED"}`), http.StatusConflict, CodeIllegalTransition)
	})
	t.Run("non-owner customer gets 403 without leaking status", func(t *testing.T) {
		for _, id := range []string{placedID, acceptedID, deliveredID} {
			requireErrorEnvelope(t, postOrderStatus(env.router, otherCustTok, id, `{"status":"CANCELLED"}`), http.StatusForbidden, CodeForbidden)
		}
	})
	t.Run("restaurant and rider get 403 on CANCELLED and CANCEL", func(t *testing.T) {
		for _, tok := range []string{restTok, riderTok} {
			for _, st := range []string{"CANCELLED", "CANCEL"} {
				requireErrorEnvelope(t, postOrderStatus(env.router, tok, acceptedID, fmt.Sprintf(`{"status":%q}`, st)), http.StatusForbidden, CodeForbidden)
			}
		}
	})
	t.Run("missing token returns 401 and unknown order returns 404", func(t *testing.T) {
		requireErrorEnvelope(t, postOrderStatus(env.router, "", acceptedID, `{"status":"CANCELLED"}`), http.StatusUnauthorized, CodeUnauthorized)
		requireErrorEnvelope(t, postOrderStatus(env.router, adminTok, "99999999-9999-4999-8999-999999999999", `{"status":"CANCELLED"}`), http.StatusNotFound, CodeNotFound)
		requireErrorEnvelope(t, postOrderStatus(env.router, adminTok, "bad-id", `{"status":"CANCELLED"}`), http.StatusBadRequest, CodeValidationError)
	})
	t.Run("uppercase customer UUID claim cancels own order", func(t *testing.T) {
		upperCustTok := issueTestToken(t, env.auth, strings.ToUpper(a.customerID), auth.RoleCustomer, strings.ToUpper(a.cityID))
		rec := postOrderStatus(env.router, upperCustTok, placedID, `{"status":"CANCEL"}`)
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200; body=%s", rec.Code, rec.Body.String())
		}
		if body := decodeOrderBody(t, rec); body["cancel_reason"] != "CUSTOMER_REQUEST" {
			t.Fatalf("unexpected body: %#v", body)
		}
	})
}

func TestCancel_ConcurrentWithAcceptOffer(t *testing.T) {
	env := newOrderTestEnv(t)
	a := env.seedCity(t, "CancelVsAcceptOfferCity")
	riderID, riderTok := seedRiderWithCapacity(t, env, a.cityID, 2)
	orderID := seedReadyOrderSQL(t, env, a, "cancel-accept-race")

	offerStore := dispatch.NewOfferStore(env.pool)
	offerSvc := dispatch.NewOfferService(offerStore)
	env.router.RegisterOffers(offerSvc)
	offer, err := offerStore.CreateOffer(context.Background(), dispatch.CreateOfferParams{
		OrderID:        orderID,
		ExpectedCityID: a.cityID,
		RiderID:        riderID,
		OfferTTL:       30 * time.Second,
	})
	if err != nil {
		t.Fatalf("CreateOffer: %v", err)
	}

	start := make(chan struct{})
	var cancelRec, acceptRec *httptest.ResponseRecorder
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		<-start
		cancelRec = postOrderStatus(env.router, a.custToken, orderID, `{"status":"CANCELLED"}`)
	}()
	go func() {
		defer wg.Done()
		<-start
		acceptRec = postAcceptOffer(env.router, riderTok, riderID, offer.ID)
	}()
	close(start)
	wg.Wait()

	if cancelRec.Code != http.StatusOK {
		t.Fatalf("cancel status = %d, want 200; body=%s", cancelRec.Code, cancelRec.Body.String())
	}

	ctx := context.Background()
	var offerStatus string
	if err := env.pool.QueryRow(ctx, `SELECT status FROM offers WHERE id = $1`, offer.ID).Scan(&offerStatus); err != nil {
		t.Fatalf("query offer: %v", err)
	}
	var activeAssignCount int
	if err := env.pool.QueryRow(ctx, `SELECT count(*) FROM assignments WHERE order_id = $1 AND status = 'ACTIVE'`, orderID).Scan(&activeAssignCount); err != nil {
		t.Fatalf("count active assignments: %v", err)
	}
	if activeAssignCount != 0 {
		t.Fatalf("active assignments after cancel = %d, want 0", activeAssignCount)
	}
	outbox := readHTTPOutbox(t, env)

	switch acceptRec.Code {
	case http.StatusConflict:
		// Cancel won first: offer revoked, no assignment created, 2 outbox rows.
		requireErrorEnvelope(t, acceptRec, http.StatusConflict, CodeOfferRevoked)
		if offerStatus != "REVOKED" || len(outbox) != 2 {
			t.Fatalf("cancel won: offer=%s outbox=%d, want REVOKED and 2", offerStatus, len(outbox))
		}
	case http.StatusOK:
		// Accept won first: cancel must have revoked the new assignment and written 3 outbox rows.
		if offerStatus != "ACCEPTED" || len(outbox) != 3 {
			t.Fatalf("accept won: offer=%s outbox=%d, want ACCEPTED and 3", offerStatus, len(outbox))
		}
		var assignStatus string
		if err := env.pool.QueryRow(ctx, `SELECT status FROM assignments WHERE order_id = $1`, orderID).Scan(&assignStatus); err != nil {
			t.Fatalf("query assignment: %v", err)
		}
		if assignStatus != "REVOKED" {
			t.Fatalf("accept won then cancelled: assignment=%s, want REVOKED", assignStatus)
		}
	default:
		t.Fatalf("accept status = %d, want 200 or 409; body=%s", acceptRec.Code, acceptRec.Body.String())
	}
}
