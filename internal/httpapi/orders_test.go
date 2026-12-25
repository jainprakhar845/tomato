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

	migrations "github.com/jainprakhar845/tomato/db/migrations"
	"github.com/jainprakhar845/tomato/internal/auth"
	"github.com/jainprakhar845/tomato/internal/orders"
	"github.com/jainprakhar845/tomato/internal/platform/postgres"
	"github.com/jainprakhar845/tomato/internal/testutil"
)

var httpOrdersSchemaSeq atomic.Uint64

type orderTestEnv struct {
	pool   *pgxpool.Pool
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

	authn := newTestAuthService()
	router := NewRouter(authn)
	router.RegisterOrders(orders.NewService(orders.NewStore(pool)))
	return orderTestEnv{pool: pool, auth: authn, router: router}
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
