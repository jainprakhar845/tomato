package httpapi

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/jainprakhar845/tomato/internal/auth"
	"github.com/jainprakhar845/tomato/internal/orders"
	"github.com/jainprakhar845/tomato/internal/payments"
	"github.com/jainprakhar845/tomato/internal/platform/clock"
)

const testWebhookSecret = "whsec_aiopen_r2_test"

func registerPaymentRoutes(env orderTestEnv, clk clock.Clock) {
	if clk == nil {
		clk = clock.NewFake(testTokenTime)
	}
	orderStore := orders.NewStore(env.pool)
	svc := payments.NewService(payments.NewStore(env.pool, orderStore), testWebhookSecret).
		WithTolerance(300 * time.Second).
		WithClock(clk)
	env.router.RegisterPayments(svc)
}

func postSignedWebhook(router http.Handler, secret string, ts int64, body string) *httptest.ResponseRecorder {
	sig := payments.ComputeSignature(secret, ts, []byte(body))
	header := fmt.Sprintf("t=%d,v1=%s", ts, hex.EncodeToString(sig))
	return postRawWebhook(router, header, body)
}

func postRawWebhook(router http.Handler, sigHeader, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, "/api/payments/webhook", bytes.NewBufferString(body))
	req.Header.Set("Content-Type", "application/json")
	if sigHeader != "" {
		req.Header.Set("X-Signature", sigHeader)
	}
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	return rec
}

func decodeWebhookResponse(t *testing.T, rec *httptest.ResponseRecorder) webhookResponse {
	t.Helper()
	var resp webhookResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("unmarshal webhook response %q: %v", rec.Body.String(), err)
	}
	return resp
}

// R4: the same event delivered concurrently and sequentially produces one
// APPLIED, one ACCEPTED order, one payments row, one RESTAURANT_ORDER_RECEIVED
// outbox row, and DUPLICATE for every replay with duplicate_count incremented.
func TestWebhook_ReplayAndConcurrent(t *testing.T) {
	env := newOrderTestEnv(t)
	actors := env.seedCity(t, "WebhookReplayCity")
	clk := clock.NewFake(testTokenTime)
	registerPaymentRoutes(env, clk)

	createRec := postOrder(env.router, actors.custToken, "wh-idem-1", `{"restaurant_id":"`+actors.restaurantID+`","lat":12.97,"lng":77.59,"total":125.50}`)
	if createRec.Code != http.StatusCreated {
		t.Fatalf("create order status = %d, want 201; body=%s", createRec.Code, createRec.Body.String())
	}
	orderID, _ := decodeOrderBody(t, createRec)["id"].(string)
	body := fmt.Sprintf(`{"id":"evt_replay_1","type":"payment.succeeded","data":{"order_id":"%s","amount":125.50}}`, orderID)

	const n = 8
	outcomes := make([]string, n)
	codes := make([]int, n)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			rec := postSignedWebhook(env.router, testWebhookSecret, testTokenTime.Unix(), body)
			codes[idx] = rec.Code
			if rec.Code == http.StatusOK {
				var resp webhookResponse
				_ = json.Unmarshal(rec.Body.Bytes(), &resp)
				outcomes[idx] = resp.Outcome
			}
		}(i)
	}
	close(start)
	wg.Wait()

	applied := 0
	duplicates := 0
	for i := 0; i < n; i++ {
		if codes[i] != http.StatusOK {
			t.Fatalf("call %d status = %d, want 200", i, codes[i])
		}
		switch outcomes[i] {
		case payments.OutcomeApplied:
			applied++
		case payments.OutcomeDuplicate:
			duplicates++
		default:
			t.Fatalf("call %d outcome = %q, want APPLIED or DUPLICATE", i, outcomes[i])
		}
	}
	if applied != 1 || duplicates != n-1 {
		t.Fatalf("outcomes = (%d applied, %d duplicate), want (1, %d)", applied, duplicates, n-1)
	}

	// One more sequential replay increments duplicate_count again.
	rec := postSignedWebhook(env.router, testWebhookSecret, testTokenTime.Unix(), body)
	if rec.Code != http.StatusOK {
		t.Fatalf("sequential replay status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	if resp := decodeWebhookResponse(t, rec); !resp.Received || resp.Outcome != payments.OutcomeDuplicate {
		t.Fatalf("sequential replay response = %+v, want received=true outcome=DUPLICATE", resp)
	}

	ctx := context.Background()
	var status string
	if err := env.pool.QueryRow(ctx, `SELECT status FROM orders WHERE id = $1`, orderID).Scan(&status); err != nil {
		t.Fatalf("query order status: %v", err)
	}
	if status != "ACCEPTED" {
		t.Fatalf("order status = %s, want ACCEPTED", status)
	}

	var dupCount int
	var evOutcome string
	if err := env.pool.QueryRow(ctx, `SELECT outcome, duplicate_count FROM webhook_events WHERE event_id = 'evt_replay_1'`).Scan(&evOutcome, &dupCount); err != nil {
		t.Fatalf("query webhook_events: %v", err)
	}
	if evOutcome != payments.OutcomeApplied || dupCount != n {
		t.Fatalf("webhook_events = (outcome=%s, duplicate_count=%d), want (APPLIED, %d)", evOutcome, dupCount, n)
	}

	var paymentCount int
	var amountMatches bool
	if err := env.pool.QueryRow(ctx, `SELECT count(*), bool_and(amount_matches) FROM payments WHERE order_id = $1`, orderID).Scan(&paymentCount, &amountMatches); err != nil {
		t.Fatalf("query payments: %v", err)
	}
	if paymentCount != 1 || !amountMatches {
		t.Fatalf("payments = (count=%d, amount_matches=%v), want (1, true)", paymentCount, amountMatches)
	}

	var outboxCount int
	var recipientType, recipientID, msgType string
	if err := env.pool.QueryRow(ctx, `
		SELECT count(*), min(recipient_type), min(recipient_id::text), min(type)
		FROM notifications_outbox
		WHERE payload->>'order_id' = $1`, orderID).Scan(&outboxCount, &recipientType, &recipientID, &msgType); err != nil {
		t.Fatalf("query outbox: %v", err)
	}
	if outboxCount != 1 || recipientType != "restaurant" || recipientID != actors.restaurantID || msgType != "RESTAURANT_ORDER_RECEIVED" {
		t.Fatalf("outbox = (count=%d, type=%s, recipient=%s:%s), want 1 RESTAURANT_ORDER_RECEIVED for %s", outboxCount, msgType, recipientType, recipientID, actors.restaurantID)
	}

	// Restaurant can now mark the accepted order READY.
	restToken := issueTestToken(t, env.auth, actors.restaurantID, auth.RoleRestaurant, actors.cityID)
	readyRec := postOrderStatus(env.router, restToken, orderID, `{"status":"READY"}`)
	if readyRec.Code != http.StatusOK {
		t.Fatalf("restaurant READY after webhook status = %d, want 200; body=%s", readyRec.Code, readyRec.Body.String())
	}
}

// R8: payment.succeeded with amount != total still accepts the order and sets
// payments.amount_matches = false; matching decimal representations set true.
func TestWebhook_AmountMismatch(t *testing.T) {
	env := newOrderTestEnv(t)
	actors := env.seedCity(t, "WebhookAmountCity")
	registerPaymentRoutes(env, clock.NewFake(testTokenTime))
	ctx := context.Background()

	createMismatch := postOrder(env.router, actors.custToken, "wh-amt-1", `{"restaurant_id":"`+actors.restaurantID+`","lat":12.97,"lng":77.59,"total":100.00}`)
	mismatchID, _ := decodeOrderBody(t, createMismatch)["id"].(string)
	rec := postSignedWebhook(env.router, testWebhookSecret, testTokenTime.Unix(),
		fmt.Sprintf(`{"id":"evt_amt_mismatch","type":"payment.succeeded","data":{"order_id":"%s","amount":99.99}}`, mismatchID))
	if rec.Code != http.StatusOK {
		t.Fatalf("mismatch webhook status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	var status string
	var matches bool
	if err := env.pool.QueryRow(ctx, `SELECT o.status, p.amount_matches FROM orders o JOIN payments p ON p.order_id = o.id WHERE o.id = $1`, mismatchID).Scan(&status, &matches); err != nil {
		t.Fatalf("query mismatch order/payment: %v", err)
	}
	if status != "ACCEPTED" || matches {
		t.Fatalf("mismatch = (status=%s, amount_matches=%v), want (ACCEPTED, false)", status, matches)
	}

	// Numeric equality ignores trailing decimal zeros (10.5 == 10.50).
	createMatch := postOrder(env.router, actors.custToken, "wh-amt-2", `{"restaurant_id":"`+actors.restaurantID+`","lat":12.97,"lng":77.59,"total":10.50}`)
	matchID, _ := decodeOrderBody(t, createMatch)["id"].(string)
	rec = postSignedWebhook(env.router, testWebhookSecret, testTokenTime.Unix(),
		fmt.Sprintf(`{"id":"evt_amt_match","type":"payment.succeeded","data":{"order_id":"%s","amount":10.5}}`, matchID))
	if rec.Code != http.StatusOK {
		t.Fatalf("match webhook status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	if err := env.pool.QueryRow(ctx, `SELECT amount_matches FROM payments WHERE order_id = $1`, matchID).Scan(&matches); err != nil {
		t.Fatalf("query match payment: %v", err)
	}
	if !matches {
		t.Fatalf("10.5 vs 10.50 amount_matches = false, want true")
	}
}

// R9: wrong secret -> 401, stale timestamp -> 401, malformed header -> 400;
// no webhook_events, payments, or outbox rows are written.
func TestWebhook_BadSignature(t *testing.T) {
	env := newOrderTestEnv(t)
	actors := env.seedCity(t, "WebhookBadSigCity")
	registerPaymentRoutes(env, clock.NewFake(testTokenTime))

	createRec := postOrder(env.router, actors.custToken, "wh-badsig-1", `{"restaurant_id":"`+actors.restaurantID+`","lat":12.97,"lng":77.59,"total":50}`)
	orderID, _ := decodeOrderBody(t, createRec)["id"].(string)
	body := fmt.Sprintf(`{"id":"evt_badsig","type":"payment.succeeded","data":{"order_id":"%s","amount":50}}`, orderID)

	rec := postSignedWebhook(env.router, "wrong-secret", testTokenTime.Unix(), body)
	requireErrorEnvelope(t, rec, http.StatusUnauthorized, CodeUnauthorized)

	rec = postSignedWebhook(env.router, testWebhookSecret, testTokenTime.Add(-301*time.Second).Unix(), body)
	requireErrorEnvelope(t, rec, http.StatusUnauthorized, CodeUnauthorized)

	rec = postRawWebhook(env.router, "not-a-valid-header", body)
	requireErrorEnvelope(t, rec, http.StatusBadRequest, CodeValidationError)

	rec = postRawWebhook(env.router, "", body)
	requireErrorEnvelope(t, rec, http.StatusBadRequest, CodeValidationError)

	ctx := context.Background()
	var events, pays, outbox int
	_ = env.pool.QueryRow(ctx, `SELECT count(*) FROM webhook_events`).Scan(&events)
	_ = env.pool.QueryRow(ctx, `SELECT count(*) FROM payments`).Scan(&pays)
	_ = env.pool.QueryRow(ctx, `SELECT count(*) FROM notifications_outbox`).Scan(&outbox)
	if events != 0 || pays != 0 || outbox != 0 {
		t.Fatalf("bad signatures wrote rows: events=%d payments=%d outbox=%d", events, pays, outbox)
	}
}

func TestWebhook_ValidationAndT11BoundaryErrors(t *testing.T) {
	env := newOrderTestEnv(t)
	actors := env.seedCity(t, "WebhookValidationCity")
	registerPaymentRoutes(env, clock.NewFake(testTokenTime))
	ctx := context.Background()

	createRec := postOrder(env.router, actors.custToken, "wh-val-1", `{"restaurant_id":"`+actors.restaurantID+`","lat":12.97,"lng":77.59,"total":50}`)
	orderID, _ := decodeOrderBody(t, createRec)["id"].(string)

	tests := []struct {
		name   string
		body   string
		status int
		code   string
	}{
		{"invalid json", `{`, http.StatusBadRequest, CodeValidationError},
		{"missing id", `{"type":"payment.succeeded","data":{"order_id":"` + orderID + `","amount":50}}`, http.StatusBadRequest, CodeValidationError},
		{"missing type", `{"id":"evt_v1","data":{"order_id":"` + orderID + `","amount":50}}`, http.StatusBadRequest, CodeValidationError},
		{"invalid order_id", `{"id":"evt_v2","type":"payment.succeeded","data":{"order_id":"nope","amount":50}}`, http.StatusBadRequest, CodeValidationError},
		{"string amount", `{"id":"evt_v3","type":"payment.succeeded","data":{"order_id":"` + orderID + `","amount":"50"}}`, http.StatusBadRequest, CodeValidationError},
		{"negative amount", `{"id":"evt_v4","type":"payment.succeeded","data":{"order_id":"` + orderID + `","amount":-1}}`, http.StatusBadRequest, CodeValidationError},
		{"unsupported type in T11", `{"id":"evt_v5","type":"payment.refunded","data":{"order_id":"` + orderID + `","amount":50}}`, http.StatusBadRequest, CodeValidationError},
		{"missing order in T11", `{"id":"evt_v6","type":"payment.succeeded","data":{"order_id":"99999999-9999-4999-8999-999999999999","amount":50}}`, http.StatusNotFound, CodeNotFound},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rec := postSignedWebhook(env.router, testWebhookSecret, testTokenTime.Unix(), tc.body)
			requireErrorEnvelope(t, rec, tc.status, tc.code)
		})
	}

	// Accept the order, then send a genuinely new event_id for the now non-PLACED order.
	okRec := postSignedWebhook(env.router, testWebhookSecret, testTokenTime.Unix(),
		fmt.Sprintf(`{"id":"evt_ok_first","type":"payment.succeeded","data":{"order_id":"%s","amount":50}}`, orderID))
	if okRec.Code != http.StatusOK {
		t.Fatalf("first valid webhook status = %d, want 200; body=%s", okRec.Code, okRec.Body.String())
	}
	nonPlacedRec := postSignedWebhook(env.router, testWebhookSecret, testTokenTime.Unix(),
		fmt.Sprintf(`{"id":"evt_new_after_accept","type":"payment.succeeded","data":{"order_id":"%s","amount":50}}`, orderID))
	requireErrorEnvelope(t, nonPlacedRec, http.StatusConflict, CodeIllegalTransition)

	// Confirm the rolled-back non-T11 event left no webhook_events row.
	var exists bool
	if err := env.pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM webhook_events WHERE event_id = 'evt_new_after_accept')`).Scan(&exists); err != nil {
		t.Fatalf("query webhook_events: %v", err)
	}
	if exists {
		t.Fatalf("evt_new_after_accept persisted in T11; expected rollback until T21")
	}
}
