package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jainprakhar845/tomato/internal/auth"
	"github.com/jainprakhar845/tomato/internal/platform/clock"
	"github.com/jainprakhar845/tomato/internal/platform/redis"
	"github.com/jainprakhar845/tomato/internal/support"
)

func TestSupportAsk_AuthAndValidation(t *testing.T) {
	env := newOrderTestEnv(t)
	actors := env.seedCity(t, "SupportHTTPCity")

	supportSvc := support.NewService(
		support.NewStore(env.pool),
		support.NewRedisPositionReader(redis.NewTrackingStore(env.redis)),
	).WithClock(clock.System{})
	env.router.RegisterSupport(supportSvc)

	exp := time.Now().Add(time.Hour)
	restToken, err := env.auth.Issue(actors.restaurantID, auth.RoleRestaurant, actors.cityID, exp)
	if err != nil {
		t.Fatalf("issue restaurant token: %v", err)
	}
	riderToken, err := env.auth.Issue("22222222-2222-4222-8222-222222222222", auth.RoleRider, actors.cityID, exp)
	if err != nil {
		t.Fatalf("issue rider token: %v", err)
	}
	adminToken, err := env.auth.Issue(auth.AdminSubjectID, auth.RoleAdmin, "", exp)
	if err != nil {
		t.Fatalf("issue admin token: %v", err)
	}

	postAsk := func(token, body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, "/api/support/ask", bytes.NewBufferString(body))
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		env.router.ServeHTTP(rec, req)
		return rec
	}

	// Missing token -> 401.
	if rec := postAsk("", `{"order_id":"x","question":"where?"}`); rec.Code != http.StatusUnauthorized {
		t.Fatalf("no token status = %d, want 401", rec.Code)
	}
	// Wrong roles -> 403.
	for name, tok := range map[string]string{"restaurant": restToken, "rider": riderToken} {
		if rec := postAsk(tok, `{"order_id":"x","question":"where?"}`); rec.Code != http.StatusForbidden {
			t.Fatalf("%s status = %d, want 403", name, rec.Code)
		}
	}
	// Validation errors -> 400.
	for name, body := range map[string]string{
		"bad json":         `{`,
		"missing order_id": `{"question":"where is my order?"}`,
		"missing question": `{"order_id":"abc"}`,
	} {
		if rec := postAsk(actors.custToken, body); rec.Code != http.StatusBadRequest {
			t.Fatalf("%s status = %d body=%s, want 400", name, rec.Code, rec.Body.String())
		}
	}

	// Create an order for customer A.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var otherCustID string
	if err := env.pool.QueryRow(ctx, `INSERT INTO customers (city_id, name) VALUES ($1, 'other') RETURNING id`, actors.cityID).Scan(&otherCustID); err != nil {
		t.Fatalf("seed other customer: %v", err)
	}
	otherToken, err := env.auth.Issue(otherCustID, auth.RoleCustomer, actors.cityID, exp)
	if err != nil {
		t.Fatalf("issue other customer token: %v", err)
	}

	var orderID string
	if err := env.pool.QueryRow(ctx, `
INSERT INTO orders (
	city_id, restaurant_id, customer_id, idempotency_key, request_hash,
	status, total, delivery_lat, delivery_lng, payment_due_at
) VALUES ($1, $2, $3, 'cust-a-idem', 'hash', 'PLACED', 100, 12.97, 77.59, now() + interval '15 min')
RETURNING id`, actors.cityID, actors.restaurantID, actors.customerID).Scan(&orderID); err != nil {
		t.Fatalf("insert order: %v", err)
	}

	// Owner customer via idempotency key sees PLACED + payment_pending.
	rec := postAsk(actors.custToken, `{"order_id":"cust-a-idem","question":"where is my order?"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("owner ask status = %d body=%s", rec.Code, rec.Body.String())
	}
	var resp map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if _, ok := resp["answer"].(string); !ok {
		t.Fatalf("missing answer field: %v", resp)
	}
	if _, ok := resp["delay_reason"].(string); !ok {
		t.Fatalf("missing delay_reason field: %v", resp)
	}
	if resp["delay_reason"] != support.DelayPaymentPending {
		t.Fatalf("delay_reason = %v, want %q", resp["delay_reason"], support.DelayPaymentPending)
	}

	// Other customer cannot read by idempotency key -> explicit "no data found".
	rec = postAsk(otherToken, `{"order_id":"cust-a-idem","question":"where is my order?"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("other customer status = %d body=%s", rec.Code, rec.Body.String())
	}
	var otherResp supportAskResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &otherResp); err != nil {
		t.Fatalf("decode other response: %v", err)
	}
	if !strings.Contains(strings.ToLower(otherResp.Answer), "no data found") || otherResp.DelayReason != "" {
		t.Fatalf("other customer resp = %+v, want no data found", otherResp)
	}

	// Admin can classify by order UUID.
	rec = postAsk(adminToken, `{"order_id":"`+orderID+`","question":"why is it late?"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("admin ask status = %d body=%s", rec.Code, rec.Body.String())
	}
	var adminResp supportAskResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &adminResp); err != nil {
		t.Fatalf("decode admin response: %v", err)
	}
	if adminResp.DelayReason != support.DelayPaymentPending {
		t.Fatalf("admin delay_reason = %q, want %q", adminResp.DelayReason, support.DelayPaymentPending)
	}
}
