package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	goredis "github.com/redis/go-redis/v9"

	migrations "github.com/jainprakhar845/tomato/db/migrations"
	"github.com/jainprakhar845/tomato/internal/auth"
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

	// Completed assignment currently revokes rider read access (explicitly tracked for T14).
	if _, err := env.pool.Exec(ctx, `UPDATE assignments SET status = 'COMPLETED' WHERE id = $1`, assignmentID); err != nil {
		t.Fatalf("complete assignment: %v", err)
	}
	t.Run("completed rider forbidden until T14 decides", func(t *testing.T) {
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

	for _, target := range []string{"PLACED", "ACCEPTED", "PICKED_UP", "DELIVERED", "CANCELLED", "CANCEL"} {
		t.Run("unsupported target status in T08/"+target, func(t *testing.T) {
			rec := postOrderStatus(env.router, restTok, acceptedID, fmt.Sprintf(`{"status":%q}`, target))
			requireErrorEnvelope(t, rec, http.StatusConflict, CodeIllegalTransition)
			assertNoDS(t, acceptedID)
			if jobs := readJobsForOrder(t, env.redis, startID, acceptedID); len(jobs) != 0 {
				t.Fatalf("unexpected stream job enqueued for %s: %d", acceptedID, len(jobs))
			}
		})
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
