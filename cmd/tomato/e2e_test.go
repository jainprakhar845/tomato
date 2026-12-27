package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	goredis "github.com/redis/go-redis/v9"

	"github.com/jainprakhar845/tomato/internal/platform/postgres"
	"github.com/jainprakhar845/tomato/internal/platform/redis"
	"github.com/jainprakhar845/tomato/internal/testutil"
)

const testWebhookSecret = "whsec_aiopen_r2_test"

type e2eRedisTracker struct {
	mu       sync.Mutex
	cityIDs  []string
	riderIDs []string
	orderIDs []string
	orderMsg []string
	citySet  map[string]struct{}
	riderSet map[string]struct{}
	orderSet map[string]struct{}
}

func newE2ERedisTracker(t *testing.T, rdb *goredis.Client) *e2eRedisTracker {
	t.Helper()
	tr := &e2eRedisTracker{
		citySet:  make(map[string]struct{}),
		riderSet: make(map[string]struct{}),
		orderSet: make(map[string]struct{}),
	}
	t.Cleanup(func() {
		tr.mu.Lock()
		cityIDs := append([]string(nil), tr.cityIDs...)
		riderIDs := append([]string(nil), tr.riderIDs...)
		orderIDs := append([]string(nil), tr.orderIDs...)
		msgIDs := append([]string(nil), tr.orderMsg...)
		tr.mu.Unlock()

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		for _, cityID := range cityIDs {
			for _, riderID := range riderIDs {
				_ = rdb.ZRem(ctx, redis.GeoRidersKey(cityID), riderID).Err()
			}
			_ = rdb.Del(ctx, redis.GeoRidersKey(cityID)).Err()
		}
		for _, riderID := range riderIDs {
			_ = rdb.Del(ctx, redis.PosKey(riderID), redis.PingKey(riderID), redis.OrdersOfRiderKey(riderID)).Err()
		}
		for _, orderID := range orderIDs {
			_ = rdb.Del(ctx, redis.OrderGeoKey(orderID)).Err()
		}
		if len(msgIDs) > 0 {
			_ = rdb.XDel(ctx, redis.DispatchReadyStream, msgIDs...).Err()
		}
	})
	return tr
}

func (tr *e2eRedisTracker) trackOrders(orderIDs ...string) {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	for _, id := range orderIDs {
		if id == "" {
			continue
		}
		if _, ok := tr.orderSet[id]; !ok {
			tr.orderSet[id] = struct{}{}
			tr.orderIDs = append(tr.orderIDs, id)
		}
	}
}

func (tr *e2eRedisTracker) trackRiders(cityID string, riderIDs ...string) {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	if cityID != "" {
		if _, ok := tr.citySet[cityID]; !ok {
			tr.citySet[cityID] = struct{}{}
			tr.cityIDs = append(tr.cityIDs, cityID)
		}
	}
	for _, id := range riderIDs {
		if id == "" {
			continue
		}
		if _, ok := tr.riderSet[id]; !ok {
			tr.riderSet[id] = struct{}{}
			tr.riderIDs = append(tr.riderIDs, id)
		}
	}
}

func (tr *e2eRedisTracker) trackMessages(ids ...string) {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	tr.orderMsg = append(tr.orderMsg, ids...)
}

type e2eEnv struct {
	baseURL string
	dsn     string
	pool    *pgxpool.Pool
	rdb     *goredis.Client
	tracker *e2eRedisTracker
	client  *http.Client
}

type e2eEvalRider struct {
	ID       string `json:"id"`
	Token    string `json:"token"`
	Capacity int    `json:"capacity"`
}

type e2eEvalActor struct {
	ID    string `json:"id"`
	Token string `json:"token"`
}

type e2eEvalActorsResponse struct {
	Riders      []e2eEvalRider `json:"riders"`
	Restaurants []e2eEvalActor `json:"restaurants"`
	Customers   []e2eEvalActor `json:"customers"`
}

type e2eOrderResponse struct {
	ID             string     `json:"id"`
	CityID         string     `json:"city_id"`
	RestaurantID   string     `json:"restaurant_id"`
	CustomerID     string     `json:"customer_id"`
	IdempotencyKey string     `json:"idempotency_key"`
	Status         string     `json:"status"`
	Total          float64    `json:"total"`
	RiderID        *string    `json:"rider_id,omitempty"`
	PlacedAt       time.Time  `json:"placed_at"`
	AcceptedAt     *time.Time `json:"accepted_at,omitempty"`
	ReadyAt        *time.Time `json:"ready_at,omitempty"`
	PickedUpAt     *time.Time `json:"picked_up_at,omitempty"`
	DeliveredAt    *time.Time `json:"delivered_at,omitempty"`
	CancelledAt    *time.Time `json:"cancelled_at,omitempty"`
}

type e2eOfferDTO struct {
	OfferID string `json:"offer_id"`
	OrderID string `json:"order_id"`
}

// setupE2EEnv configures isolated Postgres schema + shared Redis and registers
// cleanups so LIFO execution stops servers first, deletes Redis test keys,
// closes the verification pool, and drops the scoped schema last.
func setupE2EEnv(t *testing.T) (dsn string, pool *pgxpool.Pool, rdb *goredis.Client, tracker *e2eRedisTracker) {
	t.Helper()
	rdb = testutil.Redis(t)
	dsn = scopedTestDSN(t)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	pool, err := postgres.NewPool(ctx, dsn)
	if err != nil {
		t.Fatalf("open scoped pool: %v", err)
	}
	t.Cleanup(pool.Close)

	tracker = newE2ERedisTracker(t, rdb)

	t.Setenv("DATABASE_URL", dsn)
	t.Setenv("REDIS_ADDR", os.Getenv("TOMATO_TEST_REDIS_ADDR"))
	t.Setenv("JWT_SECRET", "e2e-test-jwt-secret")
	t.Setenv("WEBHOOK_SECRET", testWebhookSecret)
	t.Setenv("EVAL_ENABLED", "true")
	return dsn, pool, rdb, tracker
}

func startServeRole(t *testing.T, opts serveOptions, wantReadySubstr string) (stdout *syncBuffer, stop func() error) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	stdout = &syncBuffer{}
	done := make(chan error, 1)
	go func() {
		done <- serveWithOptions(ctx, stdout, opts)
	}()

	var once sync.Once
	var stopErr error
	stop = func() error {
		once.Do(func() {
			cancel()
			select {
			case stopErr = <-done:
			case <-time.After(15 * time.Second):
				stopErr = fmt.Errorf("serve (role=%s) did not stop within timeout", opts.role)
			}
		})
		return stopErr
	}
	t.Cleanup(func() {
		if err := stop(); err != nil {
			t.Errorf("stop server (role=%s): %v", opts.role, err)
		}
	})

	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		if strings.Contains(stdout.String(), wantReadySubstr) {
			return stdout, stop
		}
		select {
		case err := <-done:
			t.Fatalf("serve (role=%s) exited early: %v; stdout=%q", opts.role, err, stdout.String())
		default:
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("serve (role=%s) did not report %q; stdout=%q", opts.role, wantReadySubstr, stdout.String())
	return nil, nil
}

func waitForHealthz(t *testing.T, baseURL string) {
	t.Helper()
	client := &http.Client{Timeout: time.Second}
	deadline := time.Now().Add(10 * time.Second)
	var lastErr error
	for time.Now().Before(deadline) {
		resp, err := client.Get(baseURL + "/healthz")
		if err == nil {
			body, readErr := io.ReadAll(resp.Body)
			closeErr := resp.Body.Close()
			if readErr == nil && closeErr == nil && resp.StatusCode == http.StatusOK && len(body) == 0 {
				return
			}
			lastErr = fmt.Errorf("status=%d body=%q readErr=%v closeErr=%v", resp.StatusCode, body, readErr, closeErr)
		} else {
			lastErr = err
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("GET %s/healthz did not return 200 empty body: %v", baseURL, lastErr)
}

func newE2EStack(t *testing.T, opts serveOptions) *e2eEnv {
	t.Helper()
	dsn, pool, rdb, tracker := setupE2EEnv(t)
	addr := freeHTTPAddr(t)
	t.Setenv("HTTP_ADDR", addr)
	startServeRole(t, opts, fmt.Sprintf("role=%s", opts.role))
	baseURL := "http://" + addr
	waitForHealthz(t, baseURL)
	return &e2eEnv{
		baseURL: baseURL,
		dsn:     dsn,
		pool:    pool,
		rdb:     rdb,
		tracker: tracker,
		client:  &http.Client{Timeout: 5 * time.Second},
	}
}

func (e *e2eEnv) doJSON(t *testing.T, method, path, token string, headers map[string]string, rawBody []byte) (int, http.Header, []byte) {
	t.Helper()
	var bodyReader io.Reader
	if rawBody != nil {
		bodyReader = bytes.NewReader(rawBody)
	}
	req, err := http.NewRequest(method, e.baseURL+path, bodyReader)
	if err != nil {
		t.Fatalf("build request %s %s: %v", method, path, err)
	}
	if rawBody != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := e.client.Do(req)
	if err != nil {
		t.Fatalf("%s %s failed: %v", method, path, err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read %s %s body: %v", method, path, err)
	}
	return resp.StatusCode, resp.Header, body
}

func (e *e2eEnv) seedActors(t *testing.T, riders, restaurants, customers, capacity int, lat, lng float64) e2eEvalActorsResponse {
	t.Helper()
	payload, err := json.Marshal(map[string]any{
		"riders":         riders,
		"restaurants":    restaurants,
		"customers":      customers,
		"near":           map[string]float64{"lat": lat, "lng": lng},
		"rider_capacity": capacity,
	})
	if err != nil {
		t.Fatalf("marshal eval actors body: %v", err)
	}
	status, hdr, body := e.doJSON(t, http.MethodPost, "/api/eval/actors", "", nil, payload)
	if status != http.StatusOK {
		t.Fatalf("POST /api/eval/actors status=%d body=%s", status, body)
	}
	if ct := hdr.Get("Content-Type"); !strings.Contains(ct, "application/json") {
		t.Fatalf("POST /api/eval/actors Content-Type=%q, want application/json", ct)
	}

	// Assert exact brief response shape: no missing or extra keys.
	var raw map[string]any
	if err := json.Unmarshal(body, &raw); err != nil {
		t.Fatalf("decode eval actors raw JSON: %v; body=%s", err, body)
	}
	assertExactKeys(t, "eval actors response", raw, "riders", "restaurants", "customers")
	for i, item := range mustSlice(t, "riders", raw["riders"]) {
		assertExactKeys(t, fmt.Sprintf("riders[%d]", i), mustMap(t, item), "id", "token", "capacity")
	}
	for i, item := range mustSlice(t, "restaurants", raw["restaurants"]) {
		assertExactKeys(t, fmt.Sprintf("restaurants[%d]", i), mustMap(t, item), "id", "token")
	}
	for i, item := range mustSlice(t, "customers", raw["customers"]) {
		assertExactKeys(t, fmt.Sprintf("customers[%d]", i), mustMap(t, item), "id", "token")
	}

	var parsed e2eEvalActorsResponse
	if err := json.Unmarshal(body, &parsed); err != nil {
		t.Fatalf("unmarshal eval actors response: %v", err)
	}
	if len(parsed.Riders) != riders || len(parsed.Restaurants) != restaurants || len(parsed.Customers) != customers {
		t.Fatalf("actor counts = (%d,%d,%d), want (%d,%d,%d)",
			len(parsed.Riders), len(parsed.Restaurants), len(parsed.Customers), riders, restaurants, customers)
	}

	if len(parsed.Riders) > 0 {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		var cityID string
		if err := e.pool.QueryRow(ctx, `SELECT city_id FROM riders WHERE id = $1`, parsed.Riders[0].ID).Scan(&cityID); err != nil {
			t.Fatalf("lookup eval city_id: %v", err)
		}
		ids := make([]string, len(parsed.Riders))
		for i, r := range parsed.Riders {
			ids[i] = r.ID
			if r.Capacity != capacity {
				t.Fatalf("rider %s capacity=%d, want %d", r.ID, r.Capacity, capacity)
			}
			if r.Token == "" {
				t.Fatalf("rider %s token is empty", r.ID)
			}
		}
		e.tracker.trackRiders(cityID, ids...)
	}
	return parsed
}

func (e *e2eEnv) issueAdminToken(t *testing.T) string {
	t.Helper()
	status, _, body := e.doJSON(t, http.MethodPost, "/api/eval/admin", "", nil, nil)
	if status != http.StatusOK {
		t.Fatalf("POST /api/eval/admin status=%d body=%s", status, body)
	}
	var resp struct {
		ID    string `json:"id"`
		Token string `json:"token"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		t.Fatalf("decode admin response: %v; body=%s", err, body)
	}
	if resp.ID == "" || resp.Token == "" {
		t.Fatalf("admin response missing id or token: %s", body)
	}
	return resp.Token
}

func (e *e2eEnv) streamTail(t *testing.T) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	tail, err := e.rdb.XRevRangeN(ctx, redis.DispatchReadyStream, "+", "-", 1).Result()
	if err != nil {
		t.Fatalf("XRevRangeN %s: %v", redis.DispatchReadyStream, err)
	}
	if len(tail) == 1 {
		return tail[0].ID
	}
	return "0-0"
}

func (e *e2eEnv) findOrderStreamMessages(t *testing.T, startID, orderID, wantCityID string) []string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	streams, err := e.rdb.XRead(ctx, &goredis.XReadArgs{
		Streams: []string{redis.DispatchReadyStream, startID},
		Count:   200,
		Block:   -1,
	}).Result()
	if err != nil {
		if err == goredis.Nil {
			return nil
		}
		t.Fatalf("XRead %s: %v", redis.DispatchReadyStream, err)
	}
	var ids []string
	for _, s := range streams {
		for _, m := range s.Messages {
			if m.Values["order_id"] == orderID {
				if wantCityID != "" && m.Values["city_id"] != wantCityID {
					t.Fatalf("stream msg %s city_id=%v, want %q", m.ID, m.Values["city_id"], wantCityID)
				}
				ids = append(ids, m.ID)
			}
		}
	}
	e.tracker.trackMessages(ids...)
	return ids
}

func (e *e2eEnv) waitMessagesAcked(t *testing.T, msgIDs []string) {
	t.Helper()
	if len(msgIDs) == 0 {
		t.Fatal("waitMessagesAcked called with empty msgIDs")
	}
	want := make(map[string]struct{}, len(msgIDs))
	for _, id := range msgIDs {
		want[id] = struct{}{}
	}
	ctx := context.Background()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		entries, err := e.rdb.XPendingExt(ctx, &goredis.XPendingExtArgs{
			Stream: redis.DispatchReadyStream,
			Group:  redis.DispatchConsumerGroup,
			Start:  "-",
			End:    "+",
			Count:  200,
		}).Result()
		if err == nil {
			stillPending := false
			for _, ent := range entries {
				if _, ok := want[ent.ID]; ok {
					stillPending = true
					break
				}
			}
			if !stillPending {
				return
			}
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for dispatch messages %v to be XACKed", msgIDs)
}

func (e *e2eEnv) listOffers(t *testing.T, riderID, riderToken string) []e2eOfferDTO {
	t.Helper()
	status, hdr, body := e.doJSON(t, http.MethodGet, "/api/riders/"+riderID+"/offers", riderToken, nil, nil)
	if status != http.StatusOK {
		t.Fatalf("GET /api/riders/%s/offers status=%d body=%s", riderID, status, body)
	}
	if ct := hdr.Get("Content-Type"); !strings.Contains(ct, "application/json") {
		t.Fatalf("GET offers Content-Type=%q, want application/json", ct)
	}
	var raw map[string]any
	if err := json.Unmarshal(body, &raw); err != nil {
		t.Fatalf("decode offers raw JSON: %v; body=%s", err, body)
	}
	assertExactKeys(t, "offers response", raw, "offers")
	rawList := mustSlice(t, "offers", raw["offers"])
	for i, item := range rawList {
		assertExactKeys(t, fmt.Sprintf("offers[%d]", i), mustMap(t, item), "offer_id", "order_id")
	}
	var parsed struct {
		Offers []e2eOfferDTO `json:"offers"`
	}
	if err := json.Unmarshal(body, &parsed); err != nil {
		t.Fatalf("unmarshal offers response: %v", err)
	}
	return parsed.Offers
}

func (e *e2eEnv) waitForOffer(t *testing.T, riders []e2eEvalRider, orderID string) (e2eEvalRider, e2eOfferDTO) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		for _, r := range riders {
			offers := e.listOffers(t, r.ID, r.Token)
			for _, off := range offers {
				if off.OrderID == orderID {
					return r, off
				}
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for offer for order %s across %d rider(s)", orderID, len(riders))
	return e2eEvalRider{}, e2eOfferDTO{}
}

func (e *e2eEnv) getOrder(t *testing.T, orderID, token string) (int, []byte, e2eOrderResponse) {
	t.Helper()
	status, _, body := e.doJSON(t, http.MethodGet, "/api/orders/"+orderID, token, nil, nil)
	var ord e2eOrderResponse
	if status == http.StatusOK {
		ord = decodeOrderJSON(t, body)
	}
	return status, body, ord
}

func decodeOrderJSON(t *testing.T, body []byte) e2eOrderResponse {
	t.Helper()
	var raw map[string]any
	if err := json.Unmarshal(body, &raw); err != nil {
		t.Fatalf("decode order raw JSON: %v; body=%s", err, body)
	}
	for _, required := range []string{"id", "status", "total"} {
		if _, ok := raw[required]; !ok {
			t.Fatalf("order JSON missing required field %q: %s", required, body)
		}
	}
	if _, ok := raw["total"].(float64); !ok {
		t.Fatalf("order JSON total must be a JSON number, got %T: %s", raw["total"], body)
	}
	var ord e2eOrderResponse
	if err := json.Unmarshal(body, &ord); err != nil {
		t.Fatalf("unmarshal order JSON: %v; body=%s", err, body)
	}
	return ord
}

func signWebhookHeader(secret string, ts int64, rawBody []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write([]byte(strconv.FormatInt(ts, 10)))
	_, _ = mac.Write([]byte("."))
	_, _ = mac.Write(rawBody)
	return fmt.Sprintf("t=%d,v1=%s", ts, hex.EncodeToString(mac.Sum(nil)))
}

func assertWebhookOutcome(t *testing.T, status int, body []byte, wantOutcome string) {
	t.Helper()
	if status != http.StatusOK {
		t.Fatalf("webhook status=%d, want 200; body=%s", status, body)
	}
	var raw map[string]any
	if err := json.Unmarshal(body, &raw); err != nil {
		t.Fatalf("decode webhook raw JSON: %v; body=%s", err, body)
	}
	assertExactKeys(t, "webhook response", raw, "received", "outcome")
	if received, ok := raw["received"].(bool); !ok || !received {
		t.Fatalf("webhook received=%v, want true; body=%s", raw["received"], body)
	}
	if outcome, ok := raw["outcome"].(string); !ok || outcome != wantOutcome {
		t.Fatalf("webhook outcome=%v, want %q; body=%s", raw["outcome"], wantOutcome, body)
	}
}

func assertAPIError(t *testing.T, status int, hdr http.Header, body []byte, wantStatus int, wantCode string) {
	t.Helper()
	if status != wantStatus {
		t.Fatalf("status=%d, want %d; body=%s", status, wantStatus, body)
	}
	if ct := hdr.Get("Content-Type"); !strings.Contains(ct, "application/json") {
		t.Fatalf("Content-Type=%q, want application/json; body=%s", ct, body)
	}
	var env struct {
		Error struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.Unmarshal(body, &env); err != nil {
		t.Fatalf("decode error envelope: %v; body=%s", err, body)
	}
	if env.Error.Code != wantCode {
		t.Fatalf("error.code=%q, want %q; body=%s", env.Error.Code, wantCode, body)
	}
	if strings.TrimSpace(env.Error.Message) == "" {
		t.Fatalf("error.message is empty; body=%s", body)
	}
}

func assertExactKeys(t *testing.T, label string, m map[string]any, want ...string) {
	t.Helper()
	if len(m) != len(want) {
		t.Fatalf("%s keys=%v, want exactly %v", label, m, want)
	}
	for _, k := range want {
		if _, ok := m[k]; !ok {
			t.Fatalf("%s missing key %q in %v", label, k, m)
		}
	}
}

func mustSlice(t *testing.T, label string, v any) []any {
	t.Helper()
	s, ok := v.([]any)
	if !ok {
		t.Fatalf("%s is %T, want JSON array", label, v)
	}
	return s
}

func mustMap(t *testing.T, v any) map[string]any {
	t.Helper()
	m, ok := v.(map[string]any)
	if !ok {
		t.Fatalf("value is %T, want JSON object", v)
	}
	return m
}

func assertCompletedDeliveryState(t *testing.T, pool *pgxpool.Pool, orderID, riderID, restaurantID, eventID string, wantTotal float64, wantAmountText string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	var (
		status             string
		total              float64
		cancelReason       *string
		activeAssignmentID *string
		fencingToken       int64
		hasAllTimestamps   bool
		cancelledIsNull    bool
	)
	if err := pool.QueryRow(ctx, `
SELECT
  status,
  total::double precision,
  cancel_reason,
  active_assignment_id,
  fencing_token,
  (placed_at IS NOT NULL AND accepted_at IS NOT NULL AND ready_at IS NOT NULL AND picked_up_at IS NOT NULL AND delivered_at IS NOT NULL),
  (cancelled_at IS NULL)
FROM orders
WHERE id = $1`, orderID).Scan(&status, &total, &cancelReason, &activeAssignmentID, &fencingToken, &hasAllTimestamps, &cancelledIsNull); err != nil {
		t.Fatalf("query final order %s: %v", orderID, err)
	}
	if status != "DELIVERED" {
		t.Fatalf("final order status=%q, want DELIVERED", status)
	}
	if total != wantTotal {
		t.Fatalf("final order total=%v, want %v", total, wantTotal)
	}
	if cancelReason != nil || !cancelledIsNull {
		t.Fatalf("final order unexpectedly marked cancelled: reason=%v cancelledIsNull=%v", cancelReason, cancelledIsNull)
	}
	if activeAssignmentID == nil {
		t.Fatal("final order active_assignment_id is nil, want linked COMPLETED assignment")
	}
	if fencingToken != 1 {
		t.Fatalf("final order fencing_token=%d, want 1", fencingToken)
	}
	if !hasAllTimestamps {
		t.Fatal("final order is missing one or more lifecycle timestamps")
	}

	var totalAssignments, activeAssignments int
	var assignID, assignRiderID, assignStatus string
	var assignEnded bool
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM assignments WHERE order_id = $1`, orderID).Scan(&totalAssignments); err != nil {
		t.Fatalf("count assignments: %v", err)
	}
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM assignments WHERE order_id = $1 AND status = 'ACTIVE'`, orderID).Scan(&activeAssignments); err != nil {
		t.Fatalf("count active assignments: %v", err)
	}
	if totalAssignments != 1 || activeAssignments != 0 {
		t.Fatalf("assignments total=%d active=%d, want total=1 active=0", totalAssignments, activeAssignments)
	}
	if err := pool.QueryRow(ctx, `
SELECT id, rider_id, status, (ended_at IS NOT NULL)
FROM assignments
WHERE order_id = $1`, orderID).Scan(&assignID, &assignRiderID, &assignStatus, &assignEnded); err != nil {
		t.Fatalf("query assignment row: %v", err)
	}
	if assignID != *activeAssignmentID || assignRiderID != riderID || assignStatus != "COMPLETED" || !assignEnded {
		t.Fatalf("assignment=(id=%s rider=%s status=%s ended=%v), want id=%s rider=%s COMPLETED ended=true",
			assignID, assignRiderID, assignStatus, assignEnded, *activeAssignmentID, riderID)
	}

	var totalOffers, activeOffers int
	var offerStatus string
	var offerTimestamps bool
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM offers WHERE order_id = $1`, orderID).Scan(&totalOffers); err != nil {
		t.Fatalf("count offers: %v", err)
	}
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM offers WHERE order_id = $1 AND status = 'OFFERED'`, orderID).Scan(&activeOffers); err != nil {
		t.Fatalf("count active offers: %v", err)
	}
	if totalOffers != 1 || activeOffers != 0 {
		t.Fatalf("offers total=%d active=%d, want total=1 active=0", totalOffers, activeOffers)
	}
	if err := pool.QueryRow(ctx, `
SELECT status, (accepted_at IS NOT NULL AND ended_at IS NOT NULL)
FROM offers
WHERE order_id = $1`, orderID).Scan(&offerStatus, &offerTimestamps); err != nil {
		t.Fatalf("query offer row: %v", err)
	}
	if offerStatus != "ACCEPTED" || !offerTimestamps {
		t.Fatalf("offer=(status=%s timestamps=%v), want ACCEPTED with accepted_at and ended_at set", offerStatus, offerTimestamps)
	}

	var dispatchAttempt int
	if err := pool.QueryRow(ctx, `SELECT attempt FROM dispatch_state WHERE order_id = $1`, orderID).Scan(&dispatchAttempt); err != nil {
		t.Fatalf("query dispatch_state: %v", err)
	}
	if dispatchAttempt != 0 {
		t.Fatalf("dispatch_state.attempt=%d, want 0", dispatchAttempt)
	}

	var payAmount string
	var amountMatches bool
	if err := pool.QueryRow(ctx, `SELECT amount::text, amount_matches FROM payments WHERE event_id = $1 AND order_id = $2`, eventID, orderID).
		Scan(&payAmount, &amountMatches); err != nil {
		t.Fatalf("query payment row: %v", err)
	}
	if payAmount != wantAmountText || !amountMatches {
		t.Fatalf("payment=(amount=%s amount_matches=%v), want (%s, true)", payAmount, amountMatches, wantAmountText)
	}

	var outboxCount int
	if err := pool.QueryRow(ctx, `
SELECT count(*)
FROM notifications_outbox
WHERE recipient_type = 'restaurant'
  AND recipient_id = $1
  AND type = 'RESTAURANT_ORDER_RECEIVED'
  AND payload->>'order_id' = $2`, restaurantID, orderID).Scan(&outboxCount); err != nil {
		t.Fatalf("count outbox rows: %v", err)
	}
	if outboxCount != 1 {
		t.Fatalf("RESTAURANT_ORDER_RECEIVED outbox count=%d, want 1", outboxCount)
	}
}

// TestE2E_HappyPath implements E2E-1 (docs/PLAN.md §11, T15):
// create -> pay -> READY -> async worker offer -> accept -> PICKED_UP -> DELIVERED
// through the public HTTP API with eval actors on a running role=all binary.
func TestE2E_HappyPath(t *testing.T) {
	env := newE2EStack(t, serveOptions{role: roleAll, workers: 2})
	adminToken := env.issueAdminToken(t)

	actors := env.seedActors(t, 1, 1, 1, 2, 12.9716, 77.5946)
	rider := actors.Riders[0]
	rest := actors.Restaurants[0]
	cust := actors.Customers[0]

	// 1. Create order (PLACED).
	idemKey := fmt.Sprintf("e2e-happy-%d", time.Now().UnixNano())
	createBody := []byte(fmt.Sprintf(
		`{"restaurant_id":%q,"lat":12.975,"lng":77.600,"items":[{"item_id":"item-1","name":"Dosa","qty":2,"price":125.50}]}`,
		rest.ID,
	))
	status, _, body := env.doJSON(t, http.MethodPost, "/api/orders", cust.Token, map[string]string{
		"Idempotency-Key": idemKey,
	}, createBody)
	if status != http.StatusCreated {
		t.Fatalf("POST /api/orders status=%d, want 201; body=%s", status, body)
	}
	created := decodeOrderJSON(t, body)
	if created.Status != "PLACED" || created.Total != 251 || created.IdempotencyKey != idemKey {
		t.Fatalf("created order=%+v, want status=PLACED total=251 idempotency_key=%s", created, idemKey)
	}
	if created.RiderID != nil || created.AcceptedAt != nil || created.ReadyAt != nil || created.PickedUpAt != nil || created.DeliveredAt != nil {
		t.Fatalf("created order has unexpected lifecycle fields: %+v", created)
	}
	orderID := created.ID

	// Verify GET as customer while PLACED.
	getStatus, _, gotPlaced := env.getOrder(t, orderID, cust.Token)
	if getStatus != http.StatusOK || gotPlaced.ID != orderID || gotPlaced.Status != "PLACED" || gotPlaced.Total != 251 {
		t.Fatalf("GET PLACED order=(%d, %+v)", getStatus, gotPlaced)
	}

	// 2. Signed payment.succeeded webhook (PLACED -> ACCEPTED).
	eventID := fmt.Sprintf("evt-e2e-%d", time.Now().UnixNano())
	whBody := []byte(fmt.Sprintf(
		`{"id":%q,"type":"payment.succeeded","data":{"order_id":%q,"amount":251.00}}`,
		eventID, orderID,
	))
	whStatus, _, whResp := env.doJSON(t, http.MethodPost, "/api/payments/webhook", "", map[string]string{
		"X-Signature": signWebhookHeader(testWebhookSecret, time.Now().Unix(), whBody),
	}, whBody)
	assertWebhookOutcome(t, whStatus, whResp, "APPLIED")

	getStatus, _, gotAccepted := env.getOrder(t, orderID, rest.Token)
	if getStatus != http.StatusOK || gotAccepted.Status != "ACCEPTED" || gotAccepted.Total != 251 || gotAccepted.AcceptedAt == nil {
		t.Fatalf("GET ACCEPTED order=(%d, %+v)", getStatus, gotAccepted)
	}

	// 3. Restaurant marks order READY (commits dispatch_state + XADDs wake-up).
	tailBeforeReady := env.streamTail(t)
	status, _, body = env.doJSON(t, http.MethodPost, "/api/orders/"+orderID+"/status", rest.Token, nil, []byte(`{"status":"READY"}`))
	if status != http.StatusOK {
		t.Fatalf("mark READY status=%d, want 200; body=%s", status, body)
	}
	readyOrd := decodeOrderJSON(t, body)
	if readyOrd.ID != orderID || readyOrd.Status != "READY" || readyOrd.Total != 251 || readyOrd.ReadyAt == nil {
		t.Fatalf("READY order=%+v", readyOrd)
	}

	msgIDs := env.findOrderStreamMessages(t, tailBeforeReady, orderID, created.CityID)
	if len(msgIDs) != 1 {
		t.Fatalf("dispatch:ready messages for order %s = %v, want 1", orderID, msgIDs)
	}

	// 4. Async dispatch worker offers the order to the nearby online rider.
	_, offer := env.waitForOffer(t, actors.Riders, orderID)
	if offer.OrderID != orderID || offer.OfferID == "" {
		t.Fatalf("unexpected offer %+v for order %s", offer, orderID)
	}
	env.waitMessagesAcked(t, msgIDs)

	// 5. Rider accepts the offer.
	status, _, body = env.doJSON(t, http.MethodPost, "/api/riders/"+rider.ID+"/offers/"+offer.OfferID+"/accept", rider.Token, nil, nil)
	if status != http.StatusOK {
		t.Fatalf("accept offer status=%d, want 200; body=%s", status, body)
	}
	var acceptRaw map[string]any
	if err := json.Unmarshal(body, &acceptRaw); err != nil {
		t.Fatalf("decode accept JSON: %v; body=%s", err, body)
	}
	assertExactKeys(t, "accept response", acceptRaw, "offer_id", "order_id", "status")
	if acceptRaw["offer_id"] != offer.OfferID || acceptRaw["order_id"] != orderID || acceptRaw["status"] != "ACCEPTED" {
		t.Fatalf("accept response=%v, want offer_id=%s order_id=%s status=ACCEPTED", acceptRaw, offer.OfferID, orderID)
	}

	if remaining := env.listOffers(t, rider.ID, rider.Token); len(remaining) != 0 {
		t.Fatalf("offers after accept=%v, want empty", remaining)
	}
	getStatus, _, gotAssigned := env.getOrder(t, orderID, rider.Token)
	if getStatus != http.StatusOK || gotAssigned.Status != "READY" || gotAssigned.RiderID == nil || *gotAssigned.RiderID != rider.ID {
		t.Fatalf("GET assigned order as rider=(%d, %+v)", getStatus, gotAssigned)
	}

	// 6. Rider marks PICKED_UP.
	status, _, body = env.doJSON(t, http.MethodPost, "/api/orders/"+orderID+"/status", rider.Token, nil, []byte(`{"status":"PICKED_UP"}`))
	if status != http.StatusOK {
		t.Fatalf("mark PICKED_UP status=%d, want 200; body=%s", status, body)
	}
	pickedUp := decodeOrderJSON(t, body)
	if pickedUp.ID != orderID || pickedUp.Status != "PICKED_UP" || pickedUp.Total != 251 || pickedUp.PickedUpAt == nil {
		t.Fatalf("PICKED_UP order=%+v", pickedUp)
	}
	if pickedUp.RiderID == nil || *pickedUp.RiderID != rider.ID {
		t.Fatalf("PICKED_UP rider_id=%v, want %s", pickedUp.RiderID, rider.ID)
	}

	getStatus, _, gotPickedCust := env.getOrder(t, orderID, cust.Token)
	if getStatus != http.StatusOK || gotPickedCust.Status != "PICKED_UP" || gotPickedCust.RiderID == nil || *gotPickedCust.RiderID != rider.ID {
		t.Fatalf("GET PICKED_UP as customer=(%d, %+v)", getStatus, gotPickedCust)
	}

	// 7. Rider marks DELIVERED.
	status, _, body = env.doJSON(t, http.MethodPost, "/api/orders/"+orderID+"/status", rider.Token, nil, []byte(`{"status":"DELIVERED"}`))
	if status != http.StatusOK {
		t.Fatalf("mark DELIVERED status=%d, want 200; body=%s", status, body)
	}
	delivered := decodeOrderJSON(t, body)
	if delivered.ID != orderID || delivered.Status != "DELIVERED" || delivered.Total != 251 || delivered.DeliveredAt == nil {
		t.Fatalf("DELIVERED order=%+v", delivered)
	}
	if delivered.RiderID != nil {
		t.Fatalf("DELIVERED rider_id=%v, want omitted", *delivered.RiderID)
	}

	// Post-DELIVERED read matrix: customer/restaurant/admin get 200, rider gets 403 (T14 decision).
	for name, tok := range map[string]string{
		"customer":   cust.Token,
		"restaurant": rest.Token,
		"admin":      adminToken,
	} {
		st, raw, ord := env.getOrder(t, orderID, tok)
		if st != http.StatusOK || ord.ID != orderID || ord.Status != "DELIVERED" || ord.Total != 251 || ord.RiderID != nil {
			t.Fatalf("post-DELIVERED GET as %s = (%d, %s)", name, st, raw)
		}
	}
	st, hdr, raw := env.doJSON(t, http.MethodGet, "/api/orders/"+orderID, rider.Token, nil, nil)
	assertAPIError(t, st, hdr, raw, http.StatusForbidden, "FORBIDDEN")

	// 8. Final DB invariants.
	assertCompletedDeliveryState(t, env.pool, orderID, rider.ID, rest.ID, eventID, 251, "251.00")

	var dupCount int
	var outcome string
	if err := env.pool.QueryRow(context.Background(), `SELECT outcome, duplicate_count FROM webhook_events WHERE event_id = $1`, eventID).
		Scan(&outcome, &dupCount); err != nil {
		t.Fatalf("query webhook_events: %v", err)
	}
	if outcome != "APPLIED" || dupCount != 0 {
		t.Fatalf("webhook_events=(%s, %d), want (APPLIED, 0)", outcome, dupCount)
	}
}

// TestE2E_SplitRoles_APIAndWorker proves dispatch runs exclusively in the
// worker role (never inside HTTP handlers): READY commits dispatch_state and
// enqueues without creating an offer while only role=api is up, and starting
// a separate role=worker process completes assignment.
func TestE2E_SplitRoles_APIAndWorker(t *testing.T) {
	_, pool, rdb, tracker := setupE2EEnv(t)
	addr := freeHTTPAddr(t)
	t.Setenv("HTTP_ADDR", addr)
	startServeRole(t, serveOptions{role: roleAPI}, "role=api")
	baseURL := "http://" + addr
	waitForHealthz(t, baseURL)

	env := &e2eEnv{
		baseURL: baseURL,
		pool:    pool,
		rdb:     rdb,
		tracker: tracker,
		client:  &http.Client{Timeout: 5 * time.Second},
	}

	actors := env.seedActors(t, 1, 1, 1, 1, 12.9716, 77.5946)
	rider := actors.Riders[0]
	rest := actors.Restaurants[0]
	cust := actors.Customers[0]

	createBody := []byte(fmt.Sprintf(`{"restaurant_id":%q,"lat":12.973,"lng":77.595,"total":99.50}`, rest.ID))
	st, _, body := env.doJSON(t, http.MethodPost, "/api/orders", cust.Token, map[string]string{
		"Idempotency-Key": fmt.Sprintf("e2e-split-%d", time.Now().UnixNano()),
	}, createBody)
	if st != http.StatusCreated {
		t.Fatalf("create order status=%d body=%s", st, body)
	}
	order := decodeOrderJSON(t, body)

	eventID := fmt.Sprintf("evt-split-%d", time.Now().UnixNano())
	whBody := []byte(fmt.Sprintf(`{"id":%q,"type":"payment.succeeded","data":{"order_id":%q,"amount":99.50}}`, eventID, order.ID))
	st, _, body = env.doJSON(t, http.MethodPost, "/api/payments/webhook", "", map[string]string{
		"X-Signature": signWebhookHeader(testWebhookSecret, time.Now().Unix(), whBody),
	}, whBody)
	assertWebhookOutcome(t, st, body, "APPLIED")

	tail := env.streamTail(t)
	st, _, body = env.doJSON(t, http.MethodPost, "/api/orders/"+order.ID+"/status", rest.Token, nil, []byte(`{"status":"READY"}`))
	if st != http.StatusOK {
		t.Fatalf("READY status=%d body=%s", st, body)
	}
	msgIDs := env.findOrderStreamMessages(t, tail, order.ID, order.CityID)
	if len(msgIDs) != 1 {
		t.Fatalf("stream messages=%v, want 1", msgIDs)
	}

	// With only role=api running, no offer may be created inside the HTTP request.
	time.Sleep(250 * time.Millisecond)
	var offerCount int
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM offers WHERE order_id = $1`, order.ID).Scan(&offerCount); err != nil {
		t.Fatalf("count offers before worker: %v", err)
	}
	if offerCount != 0 {
		t.Fatalf("offers before worker started=%d, want 0 (dispatch must never run in HTTP request)", offerCount)
	}

	// Start the separate worker process.
	startServeRole(t, serveOptions{role: roleWorker, workers: 2}, "role=worker, workers=2")

	_, offer := env.waitForOffer(t, actors.Riders, order.ID)
	env.waitMessagesAcked(t, msgIDs)

	st, _, body = env.doJSON(t, http.MethodPost, "/api/riders/"+rider.ID+"/offers/"+offer.OfferID+"/accept", rider.Token, nil, nil)
	if st != http.StatusOK {
		t.Fatalf("accept status=%d body=%s", st, body)
	}
	st, _, body = env.doJSON(t, http.MethodPost, "/api/orders/"+order.ID+"/status", rider.Token, nil, []byte(`{"status":"PICKED_UP"}`))
	if st != http.StatusOK {
		t.Fatalf("PICKED_UP status=%d body=%s", st, body)
	}
	st, _, body = env.doJSON(t, http.MethodPost, "/api/orders/"+order.ID+"/status", rider.Token, nil, []byte(`{"status":"DELIVERED"}`))
	if st != http.StatusOK {
		t.Fatalf("DELIVERED status=%d body=%s", st, body)
	}
	assertCompletedDeliveryState(t, pool, order.ID, rider.ID, rest.ID, eventID, 99.5, "99.50")
}

// TestE2E_HappyPath_FailureCases exercises failure, authorization, idempotency,
// webhook validation, fence, transition, and out-of-radius deferral paths
// through the public API on the live role=all stack (Stage 1 behaviors only).
func TestE2E_HappyPath_FailureCases(t *testing.T) {
	env := newE2EStack(t, serveOptions{role: roleAll, workers: 2})

	// Seed two riders, one restaurant, one customer in Bangalore.
	blr := env.seedActors(t, 2, 1, 1, 1, 12.9716, 77.5946)
	rest := blr.Restaurants[0]
	cust := blr.Customers[0]

	// Seed a second restaurant and customer far away (Delhi, ~1740 km away) with no riders.
	del := env.seedActors(t, 0, 1, 1, 1, 28.6139, 77.2090)
	otherRest := del.Restaurants[0]
	otherCust := del.Customers[0]

	// Unauthenticated requests to protected routes -> 401.
	st, hdr, body := env.doJSON(t, http.MethodPost, "/api/orders", "", nil, []byte(`{}`))
	assertAPIError(t, st, hdr, body, http.StatusUnauthorized, "UNAUTHORIZED")
	st, hdr, body = env.doJSON(t, http.MethodGet, "/api/orders/00000000-0000-0000-0000-000000000001", "", nil, nil)
	assertAPIError(t, st, hdr, body, http.StatusUnauthorized, "UNAUTHORIZED")
	st, hdr, body = env.doJSON(t, http.MethodGet, "/api/riders/"+blr.Riders[0].ID+"/offers", "", nil, nil)
	assertAPIError(t, st, hdr, body, http.StatusUnauthorized, "UNAUTHORIZED")

	// Missing Idempotency-Key -> 400 and no row created.
	orderPayload := []byte(fmt.Sprintf(`{"restaurant_id":%q,"lat":12.975,"lng":77.600,"total":150}`, rest.ID))
	st, hdr, body = env.doJSON(t, http.MethodPost, "/api/orders", cust.Token, nil, orderPayload)
	assertAPIError(t, st, hdr, body, http.StatusBadRequest, "VALIDATION_ERROR")
	var ordersCount int
	if err := env.pool.QueryRow(context.Background(), `SELECT count(*) FROM orders`).Scan(&ordersCount); err != nil {
		t.Fatalf("count orders: %v", err)
	}
	if ordersCount != 0 {
		t.Fatalf("orders count=%d, want 0 after missing Idempotency-Key", ordersCount)
	}

	// Create order (201), replay identical body (200 same ID), reuse key with different body (409).
	idemKey := fmt.Sprintf("e2e-fail-%d", time.Now().UnixNano())
	st, _, body = env.doJSON(t, http.MethodPost, "/api/orders", cust.Token, map[string]string{"Idempotency-Key": idemKey}, orderPayload)
	if st != http.StatusCreated {
		t.Fatalf("create order status=%d, want 201; body=%s", st, body)
	}
	order := decodeOrderJSON(t, body)

	st, _, body = env.doJSON(t, http.MethodPost, "/api/orders", cust.Token, map[string]string{"Idempotency-Key": idemKey}, orderPayload)
	if st != http.StatusOK {
		t.Fatalf("replay order status=%d, want 200; body=%s", st, body)
	}
	if replay := decodeOrderJSON(t, body); replay.ID != order.ID {
		t.Fatalf("replay order id=%s, want %s", replay.ID, order.ID)
	}

	diffPayload := []byte(fmt.Sprintf(`{"restaurant_id":%q,"lat":12.975,"lng":77.600,"total":999}`, rest.ID))
	st, hdr, body = env.doJSON(t, http.MethodPost, "/api/orders", cust.Token, map[string]string{"Idempotency-Key": idemKey}, diffPayload)
	assertAPIError(t, st, hdr, body, http.StatusConflict, "IDEMPOTENCY_KEY_REUSED")

	// Cross-customer GET and cross-restaurant READY -> 403.
	st, hdr, body = env.doJSON(t, http.MethodGet, "/api/orders/"+order.ID, otherCust.Token, nil, nil)
	assertAPIError(t, st, hdr, body, http.StatusForbidden, "FORBIDDEN")
	st, hdr, body = env.doJSON(t, http.MethodPost, "/api/orders/"+order.ID+"/status", otherRest.Token, nil, []byte(`{"status":"READY"}`))
	assertAPIError(t, st, hdr, body, http.StatusForbidden, "FORBIDDEN")
	st, hdr, body = env.doJSON(t, http.MethodPost, "/api/orders/"+order.ID+"/status", cust.Token, nil, []byte(`{"status":"READY"}`))
	assertAPIError(t, st, hdr, body, http.StatusForbidden, "FORBIDDEN")

	// Restaurant cannot mark an unpaid PLACED order READY -> 409, no dispatch_state row.
	st, hdr, body = env.doJSON(t, http.MethodPost, "/api/orders/"+order.ID+"/status", rest.Token, nil, []byte(`{"status":"READY"}`))
	assertAPIError(t, st, hdr, body, http.StatusConflict, "ILLEGAL_TRANSITION")
	var dsCount int
	if err := env.pool.QueryRow(context.Background(), `SELECT count(*) FROM dispatch_state WHERE order_id = $1`, order.ID).Scan(&dsCount); err != nil {
		t.Fatalf("count dispatch_state: %v", err)
	}
	if dsCount != 0 {
		t.Fatalf("dispatch_state count=%d, want 0 for unpaid READY rejection", dsCount)
	}

	// Bad webhook signatures: malformed header (400), stale timestamp (401), wrong secret (401).
	eventID := fmt.Sprintf("evt-fail-%d", time.Now().UnixNano())
	whBody := []byte(fmt.Sprintf(`{"id":%q,"type":"payment.succeeded","data":{"order_id":%q,"amount":150}}`, eventID, order.ID))
	st, hdr, body = env.doJSON(t, http.MethodPost, "/api/payments/webhook", "", map[string]string{
		"X-Signature": "not-a-valid-header",
	}, whBody)
	assertAPIError(t, st, hdr, body, http.StatusBadRequest, "VALIDATION_ERROR")

	st, hdr, body = env.doJSON(t, http.MethodPost, "/api/payments/webhook", "", map[string]string{
		"X-Signature": signWebhookHeader(testWebhookSecret, time.Now().Unix()-301, whBody),
	}, whBody)
	assertAPIError(t, st, hdr, body, http.StatusUnauthorized, "UNAUTHORIZED")

	st, hdr, body = env.doJSON(t, http.MethodPost, "/api/payments/webhook", "", map[string]string{
		"X-Signature": signWebhookHeader("wrong-secret", time.Now().Unix(), whBody),
	}, whBody)
	assertAPIError(t, st, hdr, body, http.StatusUnauthorized, "UNAUTHORIZED")

	var whCount int
	if err := env.pool.QueryRow(context.Background(), `SELECT count(*) FROM webhook_events`).Scan(&whCount); err != nil {
		t.Fatalf("count webhook_events: %v", err)
	}
	if whCount != 0 {
		t.Fatalf("webhook_events count=%d, want 0 after rejected signatures", whCount)
	}

	// Valid webhook applies once; replay reports DUPLICATE and increments duplicate_count.
	st, _, body = env.doJSON(t, http.MethodPost, "/api/payments/webhook", "", map[string]string{
		"X-Signature": signWebhookHeader(testWebhookSecret, time.Now().Unix(), whBody),
	}, whBody)
	assertWebhookOutcome(t, st, body, "APPLIED")

	st, _, body = env.doJSON(t, http.MethodPost, "/api/payments/webhook", "", map[string]string{
		"X-Signature": signWebhookHeader(testWebhookSecret, time.Now().Unix(), whBody),
	}, whBody)
	assertWebhookOutcome(t, st, body, "DUPLICATE")

	var dupCount int
	if err := env.pool.QueryRow(context.Background(), `SELECT duplicate_count FROM webhook_events WHERE event_id = $1`, eventID).Scan(&dupCount); err != nil {
		t.Fatalf("query duplicate_count: %v", err)
	}
	if dupCount != 1 {
		t.Fatalf("duplicate_count=%d, want 1", dupCount)
	}

	// Mark READY and wait for exactly one of the two Bangalore riders to get the offer.
	tail := env.streamTail(t)
	st, _, body = env.doJSON(t, http.MethodPost, "/api/orders/"+order.ID+"/status", rest.Token, nil, []byte(`{"status":"READY"}`))
	if st != http.StatusOK {
		t.Fatalf("READY status=%d body=%s", st, body)
	}
	msgIDs := env.findOrderStreamMessages(t, tail, order.ID, order.CityID)
	offeredRider, offer := env.waitForOffer(t, blr.Riders, order.ID)
	env.waitMessagesAcked(t, msgIDs)

	var otherRider e2eEvalRider
	for _, r := range blr.Riders {
		if r.ID != offeredRider.ID {
			otherRider = r
		}
	}

	// Verify only one offer row exists and the other rider cannot list or accept it.
	var offerRowCount int
	if err := env.pool.QueryRow(context.Background(), `SELECT count(*) FROM offers WHERE order_id = $1`, order.ID).Scan(&offerRowCount); err != nil {
		t.Fatalf("count offers: %v", err)
	}
	if offerRowCount != 1 {
		t.Fatalf("offer row count=%d, want 1", offerRowCount)
	}
	if got := env.listOffers(t, otherRider.ID, otherRider.Token); len(got) != 0 {
		t.Fatalf("other rider offers=%v, want empty", got)
	}
	st, hdr, body = env.doJSON(t, http.MethodGet, "/api/riders/"+offeredRider.ID+"/offers", otherRider.Token, nil, nil)
	assertAPIError(t, st, hdr, body, http.StatusForbidden, "FORBIDDEN")
	st, hdr, body = env.doJSON(t, http.MethodPost, "/api/riders/"+offeredRider.ID+"/offers/"+offer.OfferID+"/accept", otherRider.Token, nil, nil)
	assertAPIError(t, st, hdr, body, http.StatusForbidden, "FORBIDDEN")
	st, hdr, body = env.doJSON(t, http.MethodPost, "/api/riders/"+otherRider.ID+"/offers/"+offer.OfferID+"/accept", otherRider.Token, nil, nil)
	assertAPIError(t, st, hdr, body, http.StatusConflict, "CONFLICT")

	// Offered rider accepts; duplicate accept fails with 409.
	st, _, body = env.doJSON(t, http.MethodPost, "/api/riders/"+offeredRider.ID+"/offers/"+offer.OfferID+"/accept", offeredRider.Token, nil, nil)
	if st != http.StatusOK {
		t.Fatalf("accept status=%d body=%s", st, body)
	}
	st, hdr, body = env.doJSON(t, http.MethodPost, "/api/riders/"+offeredRider.ID+"/offers/"+offer.OfferID+"/accept", offeredRider.Token, nil, nil)
	assertAPIError(t, st, hdr, body, http.StatusConflict, "CONFLICT")

	// Rider fence & illegal transitions.
	st, hdr, body = env.doJSON(t, http.MethodPost, "/api/orders/"+order.ID+"/status", cust.Token, nil, []byte(`{"status":"PICKED_UP"}`))
	assertAPIError(t, st, hdr, body, http.StatusForbidden, "FORBIDDEN")
	st, hdr, body = env.doJSON(t, http.MethodPost, "/api/orders/"+order.ID+"/status", otherRider.Token, nil, []byte(`{"status":"PICKED_UP"}`))
	assertAPIError(t, st, hdr, body, http.StatusConflict, "CONFLICT")
	st, hdr, body = env.doJSON(t, http.MethodPost, "/api/orders/"+order.ID+"/status", offeredRider.Token, nil, []byte(`{"status":"DELIVERED"}`))
	assertAPIError(t, st, hdr, body, http.StatusConflict, "ILLEGAL_TRANSITION")

	// Complete PICKED_UP and DELIVERED; duplicates return 409 ILLEGAL_TRANSITION.
	st, _, body = env.doJSON(t, http.MethodPost, "/api/orders/"+order.ID+"/status", offeredRider.Token, nil, []byte(`{"status":"PICKED_UP"}`))
	if st != http.StatusOK {
		t.Fatalf("PICKED_UP status=%d body=%s", st, body)
	}
	st, hdr, body = env.doJSON(t, http.MethodPost, "/api/orders/"+order.ID+"/status", offeredRider.Token, nil, []byte(`{"status":"PICKED_UP"}`))
	assertAPIError(t, st, hdr, body, http.StatusConflict, "ILLEGAL_TRANSITION")

	st, _, body = env.doJSON(t, http.MethodPost, "/api/orders/"+order.ID+"/status", offeredRider.Token, nil, []byte(`{"status":"DELIVERED"}`))
	if st != http.StatusOK {
		t.Fatalf("DELIVERED status=%d body=%s", st, body)
	}
	st, hdr, body = env.doJSON(t, http.MethodPost, "/api/orders/"+order.ID+"/status", offeredRider.Token, nil, []byte(`{"status":"DELIVERED"}`))
	assertAPIError(t, st, hdr, body, http.StatusConflict, "ILLEGAL_TRANSITION")
	st, hdr, body = env.doJSON(t, http.MethodGet, "/api/orders/"+order.ID, offeredRider.Token, nil, nil)
	assertAPIError(t, st, hdr, body, http.StatusForbidden, "FORBIDDEN")

	assertCompletedDeliveryState(t, env.pool, order.ID, offeredRider.ID, rest.ID, eventID, 150, "150.00")

	// Far-away restaurant (no rider within 10 km): worker defers with backoff and ACKs.
	farPayload := []byte(fmt.Sprintf(`{"restaurant_id":%q,"lat":28.620,"lng":77.210,"total":50}`, otherRest.ID))
	st, _, body = env.doJSON(t, http.MethodPost, "/api/orders", otherCust.Token, map[string]string{
		"Idempotency-Key": fmt.Sprintf("e2e-far-%d", time.Now().UnixNano()),
	}, farPayload)
	if st != http.StatusCreated {
		t.Fatalf("create far order status=%d body=%s", st, body)
	}
	farOrder := decodeOrderJSON(t, body)

	farEventID := fmt.Sprintf("evt-far-%d", time.Now().UnixNano())
	farWH := []byte(fmt.Sprintf(`{"id":%q,"type":"payment.succeeded","data":{"order_id":%q,"amount":50}}`, farEventID, farOrder.ID))
	st, _, body = env.doJSON(t, http.MethodPost, "/api/payments/webhook", "", map[string]string{
		"X-Signature": signWebhookHeader(testWebhookSecret, time.Now().Unix(), farWH),
	}, farWH)
	assertWebhookOutcome(t, st, body, "APPLIED")

	tail = env.streamTail(t)
	st, _, body = env.doJSON(t, http.MethodPost, "/api/orders/"+farOrder.ID+"/status", otherRest.Token, nil, []byte(`{"status":"READY"}`))
	if st != http.StatusOK {
		t.Fatalf("far READY status=%d body=%s", st, body)
	}
	farMsgs := env.findOrderStreamMessages(t, tail, farOrder.ID, farOrder.CityID)
	if len(farMsgs) != 1 {
		t.Fatalf("far order stream messages=%v, want 1", farMsgs)
	}
	env.waitMessagesAcked(t, farMsgs)

	var (
		farAttempt int
		futureNext bool
		farOffers  int
	)
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if err := env.pool.QueryRow(context.Background(), `
SELECT attempt, (next_attempt_at > now())
FROM dispatch_state
WHERE order_id = $1`, farOrder.ID).Scan(&farAttempt, &futureNext); err == nil && farAttempt >= 1 {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if farAttempt != 1 || !futureNext {
		t.Fatalf("far order dispatch_state=(attempt=%d, futureNext=%v), want (1, true)", farAttempt, futureNext)
	}
	if err := env.pool.QueryRow(context.Background(), `SELECT count(*) FROM offers WHERE order_id = $1`, farOrder.ID).Scan(&farOffers); err != nil {
		t.Fatalf("count far offers: %v", err)
	}
	if farOffers != 0 {
		t.Fatalf("far order offers=%d, want 0 (no rider within 10 km)", farOffers)
	}
	for _, r := range blr.Riders {
		if offers := env.listOffers(t, r.ID, r.Token); len(offers) != 0 {
			t.Fatalf("far-away rider %s unexpectedly received offers: %v", r.ID, offers)
		}
	}
}

type e2eSSEEvent struct {
	Event string
	Data  string
}

func readE2ESSEStream(resp *http.Response, out chan<- e2eSSEEvent, errCh chan<- error) {
	br := bufio.NewReader(resp.Body)
	var cur e2eSSEEvent
	for {
		line, err := br.ReadString('\n')
		if err != nil {
			errCh <- err
			return
		}
		line = strings.TrimRight(line, "\r\n")
		if line == "" {
			if cur.Event != "" || cur.Data != "" {
				out <- cur
				cur = e2eSSEEvent{}
			}
			continue
		}
		if strings.HasPrefix(line, ":") {
			continue
		}
		if strings.HasPrefix(line, "event: ") {
			cur.Event = strings.TrimPrefix(line, "event: ")
		} else if strings.HasPrefix(line, "data: ") {
			cur.Data = strings.TrimPrefix(line, "data: ")
		}
	}
}

// TestE2E_Tracking implements E2E-2 (docs/PLAN.md §11, T20):
// opens GET /api/orders/:id/track while running create -> pay -> READY ->
// offer -> accept -> location ping -> PICKED_UP -> DELIVERED, asserting a
// status event for every transition, an assignment event on accept, and a
// location event (plus eta) carrying the ping's exact server receive ts.
func TestE2E_Tracking(t *testing.T) {
	env := newE2EStack(t, serveOptions{role: roleAll, workers: 2})

	actors := env.seedActors(t, 1, 1, 1, 2, 12.9716, 77.5946)
	rider := actors.Riders[0]
	rest := actors.Restaurants[0]
	cust := actors.Customers[0]

	// 1. Create order (PLACED).
	idemKey := fmt.Sprintf("e2e-track-%d", time.Now().UnixNano())
	createBody := []byte(fmt.Sprintf(`{"restaurant_id":%q,"lat":12.978,"lng":77.605,"total":180}`, rest.ID))
	st, _, body := env.doJSON(t, http.MethodPost, "/api/orders", cust.Token, map[string]string{
		"Idempotency-Key": idemKey,
	}, createBody)
	if st != http.StatusCreated {
		t.Fatalf("create order status=%d body=%s", st, body)
	}
	order := decodeOrderJSON(t, body)
	env.tracker.trackOrders(order.ID)

	// 2. Open SSE tracking stream before any subsequent transition.
	sseCtx, cancelSSE := context.WithCancel(context.Background())
	defer cancelSSE()
	req, err := http.NewRequestWithContext(sseCtx, http.MethodGet, env.baseURL+"/api/orders/"+order.ID+"/track", nil)
	if err != nil {
		t.Fatalf("build SSE request: %v", err)
	}
	req.Header.Set("Authorization", "Bearer "+cust.Token)
	sseClient := &http.Client{}
	resp, err := sseClient.Do(req)
	if err != nil {
		t.Fatalf("connect SSE stream: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		raw, _ := io.ReadAll(resp.Body)
		t.Fatalf("SSE status=%d, want 200; body=%s", resp.StatusCode, raw)
	}
	if ct := resp.Header.Get("Content-Type"); !strings.Contains(ct, "text/event-stream") {
		t.Fatalf("SSE Content-Type=%q, want text/event-stream", ct)
	}

	evCh := make(chan e2eSSEEvent, 32)
	errCh := make(chan error, 1)
	go readE2ESSEStream(resp, evCh, errCh)

	waitEvent := func(desc string, match func(e2eSSEEvent) bool) e2eSSEEvent {
		t.Helper()
		deadline := time.After(5 * time.Second)
		for {
			select {
			case ev := <-evCh:
				if match(ev) {
					return ev
				}
			case err := <-errCh:
				t.Fatalf("SSE stream ended while waiting for %s: %v", desc, err)
			case <-deadline:
				t.Fatalf("timed out waiting for SSE event: %s", desc)
			}
		}
	}

	isStatus := func(want string) func(e2eSSEEvent) bool {
		return func(ev e2eSSEEvent) bool {
			if ev.Event != "status" {
				return false
			}
			var p struct {
				OrderID string `json:"order_id"`
				Status  string `json:"status"`
			}
			return json.Unmarshal([]byte(ev.Data), &p) == nil && p.OrderID == order.ID && p.Status == want
		}
	}

	// Snapshot reports PLACED.
	waitEvent("status PLACED", isStatus("PLACED"))

	// 3. Pay -> ACCEPTED.
	eventID := fmt.Sprintf("evt-track-%d", time.Now().UnixNano())
	whBody := []byte(fmt.Sprintf(`{"id":%q,"type":"payment.succeeded","data":{"order_id":%q,"amount":180}}`, eventID, order.ID))
	st, _, body = env.doJSON(t, http.MethodPost, "/api/payments/webhook", "", map[string]string{
		"X-Signature": signWebhookHeader(testWebhookSecret, time.Now().Unix(), whBody),
	}, whBody)
	assertWebhookOutcome(t, st, body, "APPLIED")
	waitEvent("status ACCEPTED", isStatus("ACCEPTED"))

	// 4. READY -> dispatch worker offers -> accept.
	tail := env.streamTail(t)
	st, _, body = env.doJSON(t, http.MethodPost, "/api/orders/"+order.ID+"/status", rest.Token, nil, []byte(`{"status":"READY"}`))
	if st != http.StatusOK {
		t.Fatalf("READY status=%d body=%s", st, body)
	}
	msgIDs := env.findOrderStreamMessages(t, tail, order.ID, order.CityID)
	waitEvent("status READY", isStatus("READY"))

	_, offer := env.waitForOffer(t, actors.Riders, order.ID)
	env.waitMessagesAcked(t, msgIDs)

	st, _, body = env.doJSON(t, http.MethodPost, "/api/riders/"+rider.ID+"/offers/"+offer.OfferID+"/accept", rider.Token, nil, nil)
	if st != http.StatusOK {
		t.Fatalf("accept status=%d body=%s", st, body)
	}
	waitEvent("assignment ACTIVE", func(ev e2eSSEEvent) bool {
		if ev.Event != "assignment" {
			return false
		}
		var p struct {
			OrderID string `json:"order_id"`
			RiderID string `json:"rider_id"`
			Status  string `json:"status"`
		}
		return json.Unmarshal([]byte(ev.Data), &p) == nil && p.OrderID == order.ID && p.RiderID == rider.ID && p.Status == "ACTIVE"
	})

	// 5. Rider sends a real location ping after accept; assert location & eta carry exact pos:.ts.
	const pingLat, pingLng = 12.9735, 77.5980
	st, _, body = env.doJSON(t, http.MethodPost, "/api/riders/"+rider.ID+"/location", rider.Token, nil,
		[]byte(fmt.Sprintf(`{"lat":%v,"lng":%v}`, pingLat, pingLng)))
	if st != http.StatusNoContent {
		t.Fatalf("location ping status=%d, want 204; body=%s", st, body)
	}

	posFields, err := env.rdb.HGetAll(context.Background(), redis.PosKey(rider.ID)).Result()
	if err != nil {
		t.Fatalf("HGetAll pos: %v", err)
	}
	wantTS, err := strconv.ParseInt(posFields["ts"], 10, 64)
	if err != nil || wantTS <= 0 {
		t.Fatalf("invalid pos.ts %q: %v", posFields["ts"], err)
	}

	waitEvent("location carrying ping ts", func(ev e2eSSEEvent) bool {
		if ev.Event != "location" {
			return false
		}
		var p struct {
			OrderID string  `json:"order_id"`
			RiderID string  `json:"rider_id"`
			Lat     float64 `json:"lat"`
			Lng     float64 `json:"lng"`
			TS      int64   `json:"ts"`
		}
		return json.Unmarshal([]byte(ev.Data), &p) == nil &&
			p.OrderID == order.ID &&
			p.RiderID == rider.ID &&
			p.Lat == pingLat &&
			p.Lng == pingLng &&
			p.TS == wantTS
	})
	waitEvent("eta carrying ping ts", func(ev e2eSSEEvent) bool {
		if ev.Event != "eta" {
			return false
		}
		var p struct {
			OrderID    string `json:"order_id"`
			ETASeconds int    `json:"eta_seconds"`
			TS         int64  `json:"ts"`
		}
		return json.Unmarshal([]byte(ev.Data), &p) == nil &&
			p.OrderID == order.ID &&
			p.ETASeconds > 0 &&
			p.TS == wantTS
	})

	// 6. PICKED_UP -> status event + ordergeo updated.
	st, _, body = env.doJSON(t, http.MethodPost, "/api/orders/"+order.ID+"/status", rider.Token, nil, []byte(`{"status":"PICKED_UP"}`))
	if st != http.StatusOK {
		t.Fatalf("PICKED_UP status=%d body=%s", st, body)
	}
	waitEvent("status PICKED_UP", isStatus("PICKED_UP"))

	// 7. DELIVERED -> status event + assignment COMPLETED + Redis tracking keys cleared.
	st, _, body = env.doJSON(t, http.MethodPost, "/api/orders/"+order.ID+"/status", rider.Token, nil, []byte(`{"status":"DELIVERED"}`))
	if st != http.StatusOK {
		t.Fatalf("DELIVERED status=%d body=%s", st, body)
	}
	waitEvent("status DELIVERED", isStatus("DELIVERED"))

	isMember, err := env.rdb.SIsMember(context.Background(), redis.OrdersOfRiderKey(rider.ID), order.ID).Result()
	if err != nil {
		t.Fatalf("SIsMember orders_of: %v", err)
	}
	if isMember {
		t.Fatalf("order %s still in orders_of:%s after DELIVERED", order.ID, rider.ID)
	}
	geoExists, err := env.rdb.Exists(context.Background(), redis.OrderGeoKey(order.ID)).Result()
	if err != nil {
		t.Fatalf("Exists ordergeo: %v", err)
	}
	if geoExists != 0 {
		t.Fatalf("ordergeo:%s still exists after DELIVERED", order.ID)
	}

	assertCompletedDeliveryState(t, env.pool, order.ID, rider.ID, rest.ID, eventID, 180, "180.00")
}
