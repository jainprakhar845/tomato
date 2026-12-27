package httpapi

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"github.com/jainprakhar845/tomato/internal/auth"
	"github.com/jainprakhar845/tomato/internal/dispatch"
	"github.com/jainprakhar845/tomato/internal/orders"
	platformredis "github.com/jainprakhar845/tomato/internal/platform/redis"
	"github.com/jainprakhar845/tomato/internal/types"
)

func getRiderOffers(router http.Handler, token, riderID string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodGet, "/api/riders/"+riderID+"/offers", nil)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	return rec
}

func postAcceptOffer(router http.Handler, token, riderID, offerID string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, "/api/riders/"+riderID+"/offers/"+offerID+"/accept", nil)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	return rec
}

func seedReadyOrderSQL(t *testing.T, env orderTestEnv, actors orderTestActors, idemKey string) string {
	t.Helper()
	ctx := context.Background()
	var orderID string
	if err := env.pool.QueryRow(ctx, `
INSERT INTO orders (
  city_id, restaurant_id, customer_id, idempotency_key, request_hash,
  status, total, delivery_lat, delivery_lng, payment_due_at
) VALUES ($1, $2, $3, $4, 'hash', 'READY', 50.00, 12.98, 77.60, now() + interval '15 minutes')
RETURNING id`, actors.cityID, actors.restaurantID, actors.customerID, idemKey).Scan(&orderID); err != nil {
		t.Fatalf("seed READY order: %v", err)
	}
	if _, err := env.pool.Exec(ctx, `INSERT INTO dispatch_state (order_id, attempt, next_attempt_at) VALUES ($1, 0, now())`, orderID); err != nil {
		t.Fatalf("seed dispatch_state: %v", err)
	}
	return orderID
}

func seedOfferSQL(t *testing.T, env orderTestEnv, orderID, riderID string, status types.OfferStatus, ttl time.Duration, reason *types.RevokeReason) string {
	t.Helper()
	var r any
	if reason != nil {
		r = string(*reason)
	}
	var ended any
	if status != types.OfferOffered {
		ended = time.Now().UTC()
	}
	var id string
	if err := env.pool.QueryRow(context.Background(), `
INSERT INTO offers (order_id, rider_id, status, revoke_reason, expires_at, ended_at)
VALUES ($1, $2, $3, $4, now() + make_interval(secs => $5), $6)
RETURNING id`, orderID, riderID, string(status), r, ttl.Seconds(), ended).Scan(&id); err != nil {
		t.Fatalf("seed offer: %v", err)
	}
	return id
}

func registerOfferRoutes(env orderTestEnv) *dispatch.OfferService {
	svc := dispatch.NewOfferService(dispatch.NewOfferStore(env.pool))
	env.router.RegisterOffers(svc)
	return svc
}

func TestRiderOffers_ListShapeAndFiltering(t *testing.T) {
	env := newOrderTestEnv(t)
	actors := env.seedCity(t, "ListOffersCity")
	riderID, riderToken := seedLocationRider(t, env, actors.cityID)
	registerOfferRoutes(env)

	// Empty result encodes as [] rather than null.
	rec := getRiderOffers(env.router, riderToken, riderID)
	if rec.Code != http.StatusOK {
		t.Fatalf("empty list status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	if strings.TrimSpace(rec.Body.String()) != `{"offers":[]}` {
		t.Fatalf("empty list body = %q, want {\"offers\":[]}", strings.TrimSpace(rec.Body.String()))
	}

	orderActive := seedReadyOrderSQL(t, env, actors, "list-active")
	orderExpired := seedReadyOrderSQL(t, env, actors, "list-expired")
	orderRevoked := seedReadyOrderSQL(t, env, actors, "list-revoked")
	activeOfferID := seedOfferSQL(t, env, orderActive, riderID, types.OfferOffered, 30*time.Second, nil)
	_ = seedOfferSQL(t, env, orderExpired, riderID, types.OfferOffered, -5*time.Second, nil)
	reason := types.RevokeOrderCancelled
	_ = seedOfferSQL(t, env, orderRevoked, riderID, types.OfferRevoked, 30*time.Second, &reason)

	// Uppercase path id matches case-insensitively and returns exact brief shape.
	rec = getRiderOffers(env.router, riderToken, strings.ToUpper(riderID))
	if rec.Code != http.StatusOK {
		t.Fatalf("list status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	var payload map[string][]map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
		t.Fatalf("decode list body: %v", err)
	}
	if len(payload) != 1 || len(payload["offers"]) != 1 {
		t.Fatalf("payload = %#v, want 1 offer", payload)
	}
	entry := payload["offers"][0]
	if len(entry) != 2 || entry["offer_id"] != activeOfferID || entry["order_id"] != orderActive {
		t.Fatalf("offer entry = %#v, want exact {offer_id, order_id}", entry)
	}
}

func TestRiderOffers_AuthAndValidation(t *testing.T) {
	env := newOrderTestEnv(t)
	cityA := env.seedCity(t, "OfferAuthCityA")
	cityB := env.seedCity(t, "OfferAuthCityB")
	riderID, riderToken := seedLocationRider(t, env, cityA.cityID)
	otherRiderID, _ := seedLocationRider(t, env, cityA.cityID)
	registerOfferRoutes(env)

	expiredToken, err := env.auth.Issue(riderID, auth.RoleRider, cityA.cityID, testTokenTime.Add(-time.Minute))
	if err != nil {
		t.Fatalf("issue expired token: %v", err)
	}
	wrongCityToken := issueTestToken(t, env.auth, riderID, auth.RoleRider, cityB.cityID)
	ghostID := "99999999-9999-4999-8999-999999999999"
	ghostToken := issueTestToken(t, env.auth, ghostID, auth.RoleRider, cityA.cityID)
	restToken := issueTestToken(t, env.auth, cityA.restaurantID, auth.RoleRestaurant, cityA.cityID)
	adminToken := issueTestToken(t, env.auth, auth.AdminSubjectID, auth.RoleAdmin, "")
	validOfferID := "11111111-1111-4111-8111-111111111111"

	tests := []struct {
		name      string
		token     string
		pathRider string
		status    int
		code      string
	}{
		{"missing bearer", "", riderID, http.StatusUnauthorized, CodeUnauthorized},
		{"expired token", expiredToken, riderID, http.StatusUnauthorized, CodeUnauthorized},
		{"non-UUID subject", issueTestToken(t, env.auth, "bad", auth.RoleRider, cityA.cityID), riderID, http.StatusUnauthorized, CodeUnauthorized},
		{"non-UUID city", issueTestToken(t, env.auth, riderID, auth.RoleRider, "bad"), riderID, http.StatusUnauthorized, CodeUnauthorized},
		{"wrong city claim", wrongCityToken, riderID, http.StatusUnauthorized, CodeUnauthorized},
		{"unknown rider", ghostToken, ghostID, http.StatusUnauthorized, CodeUnauthorized},
		{"customer role", cityA.custToken, riderID, http.StatusForbidden, CodeForbidden},
		{"restaurant role", restToken, riderID, http.StatusForbidden, CodeForbidden},
		{"admin role", adminToken, riderID, http.StatusForbidden, CodeForbidden},
		{"different rider path", riderToken, otherRiderID, http.StatusForbidden, CodeForbidden},
		{"invalid rider id", riderToken, "not-a-uuid", http.StatusBadRequest, CodeValidationError},
	}

	for _, tc := range tests {
		t.Run("list/"+tc.name, func(t *testing.T) {
			rec := getRiderOffers(env.router, tc.token, tc.pathRider)
			requireErrorEnvelope(t, rec, tc.status, tc.code)
		})
		t.Run("accept/"+tc.name, func(t *testing.T) {
			rec := postAcceptOffer(env.router, tc.token, tc.pathRider, validOfferID)
			requireErrorEnvelope(t, rec, tc.status, tc.code)
		})
	}

	t.Run("accept/invalid offer uuid", func(t *testing.T) {
		rec := postAcceptOffer(env.router, riderToken, riderID, "not-a-uuid")
		requireErrorEnvelope(t, rec, http.StatusBadRequest, CodeValidationError)
	})
}

func TestRiderOffers_AcceptSuccessAndErrorSubcodes(t *testing.T) {
	env := newOrderTestEnv(t)
	actors := env.seedCity(t, "AcceptHTTPFlowCity")
	riderID, riderToken := seedLocationRider(t, env, actors.cityID)
	otherRiderID, otherRiderToken := seedLocationRider(t, env, actors.cityID)
	registerOfferRoutes(env)

	// Cap-2 rider accepts first order.
	order1 := seedReadyOrderSQL(t, env, actors, "http-accept-1")
	offer1 := seedOfferSQL(t, env, order1, riderID, types.OfferOffered, 30*time.Second, nil)

	// Unknown offer -> 404.
	requireErrorEnvelope(t,
		postAcceptOffer(env.router, riderToken, riderID, "88888888-8888-4888-8888-888888888888"),
		http.StatusNotFound, CodeNotFound,
	)

	// Concurrent accept by two riders on their own self paths (R10): one 200, one 409 CONFLICT.
	start := make(chan struct{})
	recs := make([]*httptest.ResponseRecorder, 2)
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		<-start
		recs[0] = postAcceptOffer(env.router, riderToken, riderID, offer1)
	}()
	go func() {
		defer wg.Done()
		<-start
		recs[1] = postAcceptOffer(env.router, otherRiderToken, otherRiderID, offer1)
	}()
	close(start)
	wg.Wait()

	if recs[0].Code != http.StatusOK {
		t.Fatalf("assigned rider status = %d, want 200; body=%s", recs[0].Code, recs[0].Body.String())
	}
	var accepted acceptOfferResponse
	if err := json.Unmarshal(recs[0].Body.Bytes(), &accepted); err != nil {
		t.Fatalf("decode accept response: %v", err)
	}
	if accepted.OfferID != offer1 || accepted.OrderID != order1 || accepted.Status != "ACCEPTED" {
		t.Fatalf("accept response = %#v, want offer=%s order=%s ACCEPTED", accepted, offer1, order1)
	}
	requireErrorEnvelope(t, recs[1], http.StatusConflict, CodeConflict)

	// Re-accepting already ACCEPTED offer -> 409 CONFLICT.
	requireErrorEnvelope(t, postAcceptOffer(env.router, riderToken, riderID, offer1), http.StatusConflict, CodeConflict)

	// Expired offer -> 409 OFFER_EXPIRED and DB row marked EXPIRED.
	orderExp := seedReadyOrderSQL(t, env, actors, "http-accept-exp")
	offerExp := seedOfferSQL(t, env, orderExp, riderID, types.OfferOffered, -3*time.Second, nil)
	requireErrorEnvelope(t, postAcceptOffer(env.router, riderToken, riderID, offerExp), http.StatusConflict, CodeOfferExpired)
	var expStatus string
	if err := env.pool.QueryRow(context.Background(), `SELECT status FROM offers WHERE id = $1`, offerExp).Scan(&expStatus); err != nil {
		t.Fatalf("read expired offer status: %v", err)
	}
	if expStatus != string(types.OfferExpired) {
		t.Fatalf("expired offer status = %s, want EXPIRED", expStatus)
	}

	// Revoked offer -> 409 OFFER_REVOKED.
	orderRev := seedReadyOrderSQL(t, env, actors, "http-accept-rev")
	reason := types.RevokeOrderCancelled
	offerRev := seedOfferSQL(t, env, orderRev, riderID, types.OfferRevoked, 30*time.Second, &reason)
	requireErrorEnvelope(t, postAcceptOffer(env.router, riderToken, riderID, offerRev), http.StatusConflict, CodeOfferRevoked)

	// Capacity exceeded -> 409 CAPACITY_EXCEEDED and DB row marked REVOKED (CAPACITY).
	order2 := seedReadyOrderSQL(t, env, actors, "http-accept-2")
	order3 := seedReadyOrderSQL(t, env, actors, "http-accept-3")
	offer2 := seedOfferSQL(t, env, order2, riderID, types.OfferOffered, 30*time.Second, nil)
	offer3 := seedOfferSQL(t, env, order3, riderID, types.OfferOffered, 30*time.Second, nil)
	if rec := postAcceptOffer(env.router, riderToken, riderID, offer2); rec.Code != http.StatusOK {
		t.Fatalf("second accept status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	requireErrorEnvelope(t, postAcceptOffer(env.router, riderToken, riderID, offer3), http.StatusConflict, CodeCapacityExceeded)
	var revStatus, revReason string
	if err := env.pool.QueryRow(context.Background(), `SELECT status, revoke_reason FROM offers WHERE id = $1`, offer3).Scan(&revStatus, &revReason); err != nil {
		t.Fatalf("read capacity-revoked offer: %v", err)
	}
	if revStatus != string(types.OfferRevoked) || revReason != string(types.RevokeCapacity) {
		t.Fatalf("offer3 = (%s, %s), want (REVOKED, CAPACITY)", revStatus, revReason)
	}
}

type streamEnqueuer struct {
	client *goredis.Client
	stream string
}

func (e streamEnqueuer) EnqueueReady(ctx context.Context, orderID, cityID string) error {
	return e.client.XAdd(ctx, &goredis.XAddArgs{
		Stream: e.stream,
		Values: map[string]any{"order_id": orderID, "city_id": cityID},
	}).Err()
}

// T13 acceptance test: an order marked READY with an online nearby rider is
// offered within a few seconds via the dispatch worker and appears in
// GET /api/riders/:id/offers. Uses an isolated stream/group so concurrent
// packages cannot steal jobs.
func TestRiderOffers_WorkerOffersReadyOrder(t *testing.T) {
	env := newOrderTestEnv(t)
	actors := env.seedCity(t, "WorkerOffersReadyCity")
	riderID, riderToken := seedLocationRider(t, env, actors.cityID)
	ctx := context.Background()

	stream := "dispatch:test:http:" + riderID
	group := "workers:test:http:" + riderID
	t.Cleanup(func() { _ = env.redis.Del(context.Background(), stream).Err() })

	// Mount orders with the isolated stream enqueuer so READY wakes our worker.
	router := NewRouter(env.auth)
	orderSvc := orders.NewService(orders.NewStore(env.pool))
	router.RegisterOrders(orderSvc, streamEnqueuer{client: env.redis, stream: stream})
	offerSvc := dispatch.NewOfferService(dispatch.NewOfferStore(env.pool))
	router.RegisterOffers(offerSvc)

	// Mark rider online with fresh ping near the seeded restaurant (12.97, 77.59).
	loc := platformredis.NewRiderLocationStore(env.redis).WithPingTTL(60 * time.Second)
	if _, err := loc.RecordPing(ctx, actors.cityID, riderID, 12.971, 77.591, time.Now().UTC()); err != nil {
		t.Fatalf("RecordPing: %v", err)
	}

	worker := dispatch.NewWorker(
		platformredis.NewDispatchConsumer(env.redis),
		dispatch.NewWorkerStore(env.pool),
		offerSvc,
	).
		WithStream(stream).
		WithGroup(group).
		WithWorkerCount(2).
		WithReadBlock(50 * time.Millisecond)
	if err := worker.EnsureGroup(ctx); err != nil {
		t.Fatalf("EnsureGroup: %v", err)
	}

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

	// Seed an ACCEPTED order and mark it READY through the HTTP API.
	var orderID string
	if err := env.pool.QueryRow(ctx, `
INSERT INTO orders (
  city_id, restaurant_id, customer_id, idempotency_key, request_hash,
  status, total, delivery_lat, delivery_lng, payment_due_at, accepted_at
) VALUES ($1, $2, $3, 'http-ready-dispatch', 'hash', 'ACCEPTED', 99.00, 12.98, 77.60, now() + interval '15 minutes', now())
RETURNING id`, actors.cityID, actors.restaurantID, actors.customerID).Scan(&orderID); err != nil {
		t.Fatalf("seed ACCEPTED order: %v", err)
	}
	restToken := issueTestToken(t, env.auth, actors.restaurantID, auth.RoleRestaurant, actors.cityID)
	rec := postOrderStatus(router, restToken, orderID, `{"status":"READY"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("mark READY status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		listRec := getRiderOffers(router, riderToken, riderID)
		if listRec.Code == http.StatusOK {
			var payload listRiderOffersResponse
			if err := json.Unmarshal(listRec.Body.Bytes(), &payload); err == nil && len(payload.Offers) == 1 {
				if payload.Offers[0].OrderID != orderID || payload.Offers[0].OfferID == "" {
					t.Fatalf("unexpected offer payload: %#v", payload)
				}
				return
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for order %s offer in GET /api/riders/%s/offers", orderID, riderID)
}
