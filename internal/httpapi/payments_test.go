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

// R5: payment.succeeded arriving after customer cancellation is persisted as
// ILLEGAL_STATE with 200, leaves the order CANCELLED/CUSTOMER_REQUEST, writes
// no payments or outbox rows, and replays as DUPLICATE.
func TestWebhook_AfterCancel(t *testing.T) {
	env := newOrderTestEnv(t)
	actors := env.seedCity(t, "WebhookAfterCancelCity")
	registerPaymentRoutes(env, clock.NewFake(testTokenTime))
	ctx := context.Background()

	createRec := postOrder(env.router, actors.custToken, "wh-after-cancel-1", `{"restaurant_id":"`+actors.restaurantID+`","lat":12.97,"lng":77.59,"total":80}`)
	if createRec.Code != http.StatusCreated {
		t.Fatalf("create order status = %d, want 201; body=%s", createRec.Code, createRec.Body.String())
	}
	orderID, _ := decodeOrderBody(t, createRec)["id"].(string)

	cancelRec := postOrderStatus(env.router, actors.custToken, orderID, `{"status":"CANCELLED"}`)
	if cancelRec.Code != http.StatusOK {
		t.Fatalf("cancel order status = %d, want 200; body=%s", cancelRec.Code, cancelRec.Body.String())
	}

	body := fmt.Sprintf(`{"id":"evt_after_cancel_1","type":"payment.succeeded","data":{"order_id":"%s","amount":80}}`, orderID)
	rec := postSignedWebhook(env.router, testWebhookSecret, testTokenTime.Unix(), body)
	if rec.Code != http.StatusOK {
		t.Fatalf("webhook status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	if resp := decodeWebhookResponse(t, rec); !resp.Received || resp.Outcome != payments.OutcomeIllegalState {
		t.Fatalf("response = %+v, want received=true outcome=ILLEGAL_STATE", resp)
	}

	var status, cancelReason string
	if err := env.pool.QueryRow(ctx, `SELECT status, cancel_reason FROM orders WHERE id = $1`, orderID).Scan(&status, &cancelReason); err != nil {
		t.Fatalf("query order: %v", err)
	}
	if status != "CANCELLED" || cancelReason != "CUSTOMER_REQUEST" {
		t.Fatalf("order = (%s, %s), want (CANCELLED, CUSTOMER_REQUEST)", status, cancelReason)
	}

	var evOutcome string
	var dupCount int
	if err := env.pool.QueryRow(ctx, `SELECT outcome, duplicate_count FROM webhook_events WHERE event_id = 'evt_after_cancel_1'`).Scan(&evOutcome, &dupCount); err != nil {
		t.Fatalf("query webhook_events: %v", err)
	}
	if evOutcome != payments.OutcomeIllegalState || dupCount != 0 {
		t.Fatalf("webhook_events = (%s, %d), want (ILLEGAL_STATE, 0)", evOutcome, dupCount)
	}

	var pays, outbox int
	_ = env.pool.QueryRow(ctx, `SELECT count(*) FROM payments WHERE order_id = $1`, orderID).Scan(&pays)
	_ = env.pool.QueryRow(ctx, `SELECT count(*) FROM notifications_outbox WHERE payload->>'order_id' = $1`, orderID).Scan(&outbox)
	if pays != 0 || outbox != 0 {
		t.Fatalf("unexpected side effects: payments=%d outbox=%d", pays, outbox)
	}

	// Replay reports DUPLICATE and increments duplicate_count.
	replay := postSignedWebhook(env.router, testWebhookSecret, testTokenTime.Unix(), body)
	if replay.Code != http.StatusOK {
		t.Fatalf("replay status = %d, want 200; body=%s", replay.Code, replay.Body.String())
	}
	if resp := decodeWebhookResponse(t, replay); !resp.Received || resp.Outcome != payments.OutcomeDuplicate {
		t.Fatalf("replay response = %+v, want received=true outcome=DUPLICATE", resp)
	}
	if err := env.pool.QueryRow(ctx, `SELECT duplicate_count FROM webhook_events WHERE event_id = 'evt_after_cancel_1'`).Scan(&dupCount); err != nil {
		t.Fatalf("query duplicate_count: %v", err)
	}
	if dupCount != 1 {
		t.Fatalf("duplicate_count = %d, want 1", dupCount)
	}
}

// R6: signed payment.failed for a PLACED order cancels it with PAYMENT_FAILED,
// writes no payments or outbox rows, replays as DUPLICATE, and causes a later
// payment.succeeded to record ILLEGAL_STATE.
func TestWebhook_PaymentFailed_CancelsOrder(t *testing.T) {
	env := newOrderTestEnv(t)
	actors := env.seedCity(t, "WebhookPayFailedCity")
	registerPaymentRoutes(env, clock.NewFake(testTokenTime))
	ctx := context.Background()

	cases := []struct {
		name    string
		idemKey string
		eventID string
		bodyFmt string
	}{
		{
			name:    "amount_omitted",
			idemKey: "wh-fail-omit",
			eventID: "evt_fail_omit",
			bodyFmt: `{"id":"%s","type":"payment.failed","data":{"order_id":"%s"}}`,
		},
		{
			name:    "amount_present",
			idemKey: "wh-fail-amt",
			eventID: "evt_fail_amt",
			bodyFmt: `{"id":"%s","type":"payment.failed","data":{"order_id":"%s","amount":75.00}}`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			createRec := postOrder(env.router, actors.custToken, tc.idemKey, `{"restaurant_id":"`+actors.restaurantID+`","lat":12.97,"lng":77.59,"total":75}`)
			if createRec.Code != http.StatusCreated {
				t.Fatalf("create order status = %d, want 201; body=%s", createRec.Code, createRec.Body.String())
			}
			orderID, _ := decodeOrderBody(t, createRec)["id"].(string)

			failBody := fmt.Sprintf(tc.bodyFmt, tc.eventID, orderID)
			rec := postSignedWebhook(env.router, testWebhookSecret, testTokenTime.Unix(), failBody)
			if rec.Code != http.StatusOK {
				t.Fatalf("payment.failed status = %d, want 200; body=%s", rec.Code, rec.Body.String())
			}
			if resp := decodeWebhookResponse(t, rec); !resp.Received || resp.Outcome != payments.OutcomePaymentFailed {
				t.Fatalf("payment.failed response = %+v, want received=true outcome=PAYMENT_FAILED", resp)
			}

			var (
				status       string
				cancelReason string
				cancelledSet bool
				acceptedNull bool
			)
			if err := env.pool.QueryRow(ctx, `
				SELECT status, cancel_reason, cancelled_at IS NOT NULL, accepted_at IS NULL
				FROM orders WHERE id = $1`, orderID).Scan(&status, &cancelReason, &cancelledSet, &acceptedNull); err != nil {
				t.Fatalf("query order: %v", err)
			}
			if status != "CANCELLED" || cancelReason != "PAYMENT_FAILED" || !cancelledSet || !acceptedNull {
				t.Fatalf("order = (status=%s reason=%s cancelledSet=%v acceptedNull=%v), want (CANCELLED, PAYMENT_FAILED, true, true)",
					status, cancelReason, cancelledSet, acceptedNull)
			}

			var pays, outbox int
			_ = env.pool.QueryRow(ctx, `SELECT count(*) FROM payments WHERE order_id = $1`, orderID).Scan(&pays)
			_ = env.pool.QueryRow(ctx, `SELECT count(*) FROM notifications_outbox WHERE payload->>'order_id' = $1`, orderID).Scan(&outbox)
			if pays != 0 || outbox != 0 {
				t.Fatalf("payment.failed wrote side effects: payments=%d outbox=%d", pays, outbox)
			}

			var evOutcome string
			var dupCount int
			if err := env.pool.QueryRow(ctx, `SELECT outcome, duplicate_count FROM webhook_events WHERE event_id = $1`, tc.eventID).Scan(&evOutcome, &dupCount); err != nil {
				t.Fatalf("query webhook_events: %v", err)
			}
			if evOutcome != payments.OutcomePaymentFailed || dupCount != 0 {
				t.Fatalf("webhook_events = (%s, %d), want (PAYMENT_FAILED, 0)", evOutcome, dupCount)
			}

			// Replay of the failed event returns DUPLICATE and leaves the order unchanged.
			replay := postSignedWebhook(env.router, testWebhookSecret, testTokenTime.Unix(), failBody)
			if replay.Code != http.StatusOK {
				t.Fatalf("replay status = %d, want 200; body=%s", replay.Code, replay.Body.String())
			}
			if resp := decodeWebhookResponse(t, replay); !resp.Received || resp.Outcome != payments.OutcomeDuplicate {
				t.Fatalf("replay response = %+v, want received=true outcome=DUPLICATE", resp)
			}
			if err := env.pool.QueryRow(ctx, `SELECT duplicate_count FROM webhook_events WHERE event_id = $1`, tc.eventID).Scan(&dupCount); err != nil {
				t.Fatalf("query duplicate_count: %v", err)
			}
			if dupCount != 1 {
				t.Fatalf("duplicate_count = %d, want 1", dupCount)
			}

			// Later payment.succeeded with a new event_id records ILLEGAL_STATE.
			lateID := tc.eventID + "_late_ok"
			lateBody := fmt.Sprintf(`{"id":"%s","type":"payment.succeeded","data":{"order_id":"%s","amount":75}}`, lateID, orderID)
			lateRec := postSignedWebhook(env.router, testWebhookSecret, testTokenTime.Unix(), lateBody)
			if lateRec.Code != http.StatusOK {
				t.Fatalf("late payment.succeeded status = %d, want 200; body=%s", lateRec.Code, lateRec.Body.String())
			}
			if resp := decodeWebhookResponse(t, lateRec); !resp.Received || resp.Outcome != payments.OutcomeIllegalState {
				t.Fatalf("late payment.succeeded response = %+v, want received=true outcome=ILLEGAL_STATE", resp)
			}
			_ = env.pool.QueryRow(ctx, `SELECT count(*) FROM payments WHERE order_id = $1`, orderID).Scan(&pays)
			_ = env.pool.QueryRow(ctx, `SELECT count(*) FROM notifications_outbox WHERE payload->>'order_id' = $1`, orderID).Scan(&outbox)
			if pays != 0 || outbox != 0 {
				t.Fatalf("late payment.succeeded wrote side effects: payments=%d outbox=%d", pays, outbox)
			}
		})
	}
}

// R7: payment.failed and payment.succeeded delivered concurrently with distinct
// event IDs serialize on the orders row lock; exactly one transition applies
// and the other is persisted as ILLEGAL_STATE.
func TestWebhook_FailedVsSucceededRace(t *testing.T) {
	env := newOrderTestEnv(t)
	actors := env.seedCity(t, "WebhookRaceCity")
	registerPaymentRoutes(env, clock.NewFake(testTokenTime))
	ctx := context.Background()

	const rounds = 12
	for i := 0; i < rounds; i++ {
		idemKey := fmt.Sprintf("wh-race-%d", i)
		createRec := postOrder(env.router, actors.custToken, idemKey, `{"restaurant_id":"`+actors.restaurantID+`","lat":12.97,"lng":77.59,"total":120}`)
		if createRec.Code != http.StatusCreated {
			t.Fatalf("round %d create status = %d, want 201; body=%s", i, createRec.Code, createRec.Body.String())
		}
		orderID, _ := decodeOrderBody(t, createRec)["id"].(string)

		okEventID := fmt.Sprintf("evt_race_ok_%d", i)
		failEventID := fmt.Sprintf("evt_race_fail_%d", i)
		okBody := fmt.Sprintf(`{"id":"%s","type":"payment.succeeded","data":{"order_id":"%s","amount":120}}`, okEventID, orderID)
		failBody := fmt.Sprintf(`{"id":"%s","type":"payment.failed","data":{"order_id":"%s"}}`, failEventID, orderID)

		var (
			okRec   *httptest.ResponseRecorder
			failRec *httptest.ResponseRecorder
			wg      sync.WaitGroup
		)
		start := make(chan struct{})
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			okRec = postSignedWebhook(env.router, testWebhookSecret, testTokenTime.Unix(), okBody)
		}()
		go func() {
			defer wg.Done()
			<-start
			failRec = postSignedWebhook(env.router, testWebhookSecret, testTokenTime.Unix(), failBody)
		}()
		close(start)
		wg.Wait()

		if okRec.Code != http.StatusOK || failRec.Code != http.StatusOK {
			t.Fatalf("round %d statuses = (ok=%d, fail=%d), want (200, 200)", i, okRec.Code, failRec.Code)
		}
		okOutcome := decodeWebhookResponse(t, okRec).Outcome
		failOutcome := decodeWebhookResponse(t, failRec).Outcome

		var status string
		var cancelReason *string
		if err := env.pool.QueryRow(ctx, `SELECT status, cancel_reason FROM orders WHERE id = $1`, orderID).Scan(&status, &cancelReason); err != nil {
			t.Fatalf("round %d query order: %v", i, err)
		}
		var pays, outbox int
		_ = env.pool.QueryRow(ctx, `SELECT count(*) FROM payments WHERE order_id = $1`, orderID).Scan(&pays)
		_ = env.pool.QueryRow(ctx, `SELECT count(*) FROM notifications_outbox WHERE payload->>'order_id' = $1`, orderID).Scan(&outbox)

		var dbOKOutcome, dbFailOutcome string
		if err := env.pool.QueryRow(ctx, `SELECT outcome FROM webhook_events WHERE event_id = $1`, okEventID).Scan(&dbOKOutcome); err != nil {
			t.Fatalf("round %d query ok event: %v", i, err)
		}
		if err := env.pool.QueryRow(ctx, `SELECT outcome FROM webhook_events WHERE event_id = $1`, failEventID).Scan(&dbFailOutcome); err != nil {
			t.Fatalf("round %d query fail event: %v", i, err)
		}

		switch {
		case okOutcome == payments.OutcomeApplied && failOutcome == payments.OutcomeIllegalState:
			if status != "ACCEPTED" || cancelReason != nil || pays != 1 || outbox != 1 {
				t.Fatalf("round %d succeeded winner inconsistent: status=%s reason=%v pays=%d outbox=%d", i, status, cancelReason, pays, outbox)
			}
			if dbOKOutcome != payments.OutcomeApplied || dbFailOutcome != payments.OutcomeIllegalState {
				t.Fatalf("round %d db outcomes=(%s,%s), want (APPLIED, ILLEGAL_STATE)", i, dbOKOutcome, dbFailOutcome)
			}
		case failOutcome == payments.OutcomePaymentFailed && okOutcome == payments.OutcomeIllegalState:
			if status != "CANCELLED" || cancelReason == nil || *cancelReason != "PAYMENT_FAILED" || pays != 0 || outbox != 0 {
				t.Fatalf("round %d failed winner inconsistent: status=%s reason=%v pays=%d outbox=%d", i, status, cancelReason, pays, outbox)
			}
			if dbFailOutcome != payments.OutcomePaymentFailed || dbOKOutcome != payments.OutcomeIllegalState {
				t.Fatalf("round %d db outcomes=(%s,%s), want (PAYMENT_FAILED, ILLEGAL_STATE)", i, dbFailOutcome, dbOKOutcome)
			}
		default:
			t.Fatalf("round %d unexpected outcome pair: ok=%q fail=%q", i, okOutcome, failOutcome)
		}
	}
}

func TestWebhook_ValidationAndPersistedOutcomes(t *testing.T) {
	env := newOrderTestEnv(t)
	actors := env.seedCity(t, "WebhookValidationCity")
	registerPaymentRoutes(env, clock.NewFake(testTokenTime))
	ctx := context.Background()

	createRec := postOrder(env.router, actors.custToken, "wh-val-1", `{"restaurant_id":"`+actors.restaurantID+`","lat":12.97,"lng":77.59,"total":50}`)
	orderID, _ := decodeOrderBody(t, createRec)["id"].(string)

	// Invalid payloads and bad signatures must reject with 400/401 and write zero rows.
	tests := []struct {
		name   string
		body   string
		status int
		code   string
	}{
		{"invalid json", `{`, http.StatusBadRequest, CodeValidationError},
		{"missing id", `{"type":"payment.succeeded","data":{"order_id":"` + orderID + `","amount":50}}`, http.StatusBadRequest, CodeValidationError},
		{"missing type", `{"id":"evt_v1","data":{"order_id":"` + orderID + `","amount":50}}`, http.StatusBadRequest, CodeValidationError},
		{"invalid order_id on succeeded", `{"id":"evt_v2","type":"payment.succeeded","data":{"order_id":"nope","amount":50}}`, http.StatusBadRequest, CodeValidationError},
		{"string amount", `{"id":"evt_v3","type":"payment.succeeded","data":{"order_id":"` + orderID + `","amount":"50"}}`, http.StatusBadRequest, CodeValidationError},
		{"negative amount", `{"id":"evt_v4","type":"payment.succeeded","data":{"order_id":"` + orderID + `","amount":-1}}`, http.StatusBadRequest, CodeValidationError},
		{"missing order_id on failed", `{"id":"evt_v5","type":"payment.failed","data":{}}`, http.StatusBadRequest, CodeValidationError},
		{"invalid order_id on failed", `{"id":"evt_v6","type":"payment.failed","data":{"order_id":"nope"}}`, http.StatusBadRequest, CodeValidationError},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rec := postSignedWebhook(env.router, testWebhookSecret, testTokenTime.Unix(), tc.body)
			requireErrorEnvelope(t, rec, tc.status, tc.code)
		})
	}

	// Bad signatures on payment.failed and unsupported event types must also write zero rows.
	failBody := fmt.Sprintf(`{"id":"evt_badsig_fail","type":"payment.failed","data":{"order_id":"%s"}}`, orderID)
	requireErrorEnvelope(t, postSignedWebhook(env.router, "wrong-secret", testTokenTime.Unix(), failBody), http.StatusUnauthorized, CodeUnauthorized)
	requireErrorEnvelope(t, postSignedWebhook(env.router, testWebhookSecret, testTokenTime.Add(-301*time.Second).Unix(), failBody), http.StatusUnauthorized, CodeUnauthorized)
	requireErrorEnvelope(t, postRawWebhook(env.router, "bad", `{"id":"evt_badsig_unsup","type":"payment.refunded"}`), http.StatusBadRequest, CodeValidationError)

	var count int
	if err := env.pool.QueryRow(ctx, `SELECT count(*) FROM webhook_events`).Scan(&count); err != nil {
		t.Fatalf("count webhook_events: %v", err)
	}
	if count != 0 {
		t.Fatalf("validation/signature failures wrote %d webhook_events rows, want 0", count)
	}

	// UNSUPPORTED_TYPE with existing order, missing data (NULL order_id), and unknown order_id.
	unsupExisting := postSignedWebhook(env.router, testWebhookSecret, testTokenTime.Unix(),
		fmt.Sprintf(`{"id":"evt_unsup_existing","type":"payment.refunded","data":{"order_id":"%s","amount":50}}`, orderID))
	if unsupExisting.Code != http.StatusOK || decodeWebhookResponse(t, unsupExisting).Outcome != payments.OutcomeUnsupportedType {
		t.Fatalf("unsup existing = (%d, %s), want (200, UNSUPPORTED_TYPE)", unsupExisting.Code, unsupExisting.Body.String())
	}
	unsupNoData := postSignedWebhook(env.router, testWebhookSecret, testTokenTime.Unix(),
		`{"id":"evt_unsup_nodata","type":"charge.disputed"}`)
	if unsupNoData.Code != http.StatusOK || decodeWebhookResponse(t, unsupNoData).Outcome != payments.OutcomeUnsupportedType {
		t.Fatalf("unsup nodata = (%d, %s), want (200, UNSUPPORTED_TYPE)", unsupNoData.Code, unsupNoData.Body.String())
	}
	var nullOrderID *string
	if err := env.pool.QueryRow(ctx, `SELECT order_id FROM webhook_events WHERE event_id = 'evt_unsup_nodata'`).Scan(&nullOrderID); err != nil {
		t.Fatalf("query evt_unsup_nodata: %v", err)
	}
	if nullOrderID != nil {
		t.Fatalf("evt_unsup_nodata order_id = %q, want SQL NULL", *nullOrderID)
	}
	unsupUnknownOrder := postSignedWebhook(env.router, testWebhookSecret, testTokenTime.Unix(),
		`{"id":"evt_unsup_unknown","type":"payment.refunded","data":{"order_id":"99999999-9999-4999-8999-999999999999"}}`)
	if unsupUnknownOrder.Code != http.StatusOK || decodeWebhookResponse(t, unsupUnknownOrder).Outcome != payments.OutcomeUnsupportedType {
		t.Fatalf("unsup unknown order = (%d, %s), want (200, UNSUPPORTED_TYPE)", unsupUnknownOrder.Code, unsupUnknownOrder.Body.String())
	}

	// ORPHAN_ORDER for payment.succeeded and payment.failed with missing UUID.
	orphanOK := postSignedWebhook(env.router, testWebhookSecret, testTokenTime.Unix(),
		`{"id":"evt_orphan_ok","type":"payment.succeeded","data":{"order_id":"99999999-9999-4999-8999-999999999999","amount":50}}`)
	if orphanOK.Code != http.StatusOK || decodeWebhookResponse(t, orphanOK).Outcome != payments.OutcomeOrphanOrder {
		t.Fatalf("orphan succeeded = (%d, %s), want (200, ORPHAN_ORDER)", orphanOK.Code, orphanOK.Body.String())
	}
	orphanFail := postSignedWebhook(env.router, testWebhookSecret, testTokenTime.Unix(),
		`{"id":"evt_orphan_fail","type":"payment.failed","data":{"order_id":"88888888-8888-4888-8888-888888888888"}}`)
	if orphanFail.Code != http.StatusOK || decodeWebhookResponse(t, orphanFail).Outcome != payments.OutcomeOrphanOrder {
		t.Fatalf("orphan failed = (%d, %s), want (200, ORPHAN_ORDER)", orphanFail.Code, orphanFail.Body.String())
	}

	// Accept the order, then verify ILLEGAL_STATE for both succeeded and failed (and after READY).
	okRec := postSignedWebhook(env.router, testWebhookSecret, testTokenTime.Unix(),
		fmt.Sprintf(`{"id":"evt_ok_first","type":"payment.succeeded","data":{"order_id":"%s","amount":50}}`, orderID))
	if okRec.Code != http.StatusOK || decodeWebhookResponse(t, okRec).Outcome != payments.OutcomeApplied {
		t.Fatalf("first valid webhook = (%d, %s), want (200, APPLIED)", okRec.Code, okRec.Body.String())
	}

	for _, tc := range []struct {
		id   string
		body string
	}{
		{"evt_new_after_accept", fmt.Sprintf(`{"id":"evt_new_after_accept","type":"payment.succeeded","data":{"order_id":"%s","amount":50}}`, orderID)},
		{"evt_fail_after_accept", fmt.Sprintf(`{"id":"evt_fail_after_accept","type":"payment.failed","data":{"order_id":"%s"}}`, orderID)},
	} {
		rec := postSignedWebhook(env.router, testWebhookSecret, testTokenTime.Unix(), tc.body)
		if rec.Code != http.StatusOK || decodeWebhookResponse(t, rec).Outcome != payments.OutcomeIllegalState {
			t.Fatalf("%s = (%d, %s), want (200, ILLEGAL_STATE)", tc.id, rec.Code, rec.Body.String())
		}
		var evOutcome string
		if err := env.pool.QueryRow(ctx, `SELECT outcome FROM webhook_events WHERE event_id = $1`, tc.id).Scan(&evOutcome); err != nil {
			t.Fatalf("query %s: %v", tc.id, err)
		}
		if evOutcome != payments.OutcomeIllegalState {
			t.Fatalf("%s persisted outcome = %s, want ILLEGAL_STATE", tc.id, evOutcome)
		}
	}

	restToken := issueTestToken(t, env.auth, actors.restaurantID, auth.RoleRestaurant, actors.cityID)
	if readyRec := postOrderStatus(env.router, restToken, orderID, `{"status":"READY"}`); readyRec.Code != http.StatusOK {
		t.Fatalf("mark READY status = %d, want 200; body=%s", readyRec.Code, readyRec.Body.String())
	}
	failAfterReady := postSignedWebhook(env.router, testWebhookSecret, testTokenTime.Unix(),
		fmt.Sprintf(`{"id":"evt_fail_after_ready","type":"payment.failed","data":{"order_id":"%s"}}`, orderID))
	if failAfterReady.Code != http.StatusOK || decodeWebhookResponse(t, failAfterReady).Outcome != payments.OutcomeIllegalState {
		t.Fatalf("fail after READY = (%d, %s), want (200, ILLEGAL_STATE)", failAfterReady.Code, failAfterReady.Body.String())
	}

	var status string
	var pays, outbox int
	if err := env.pool.QueryRow(ctx, `SELECT status FROM orders WHERE id = $1`, orderID).Scan(&status); err != nil {
		t.Fatalf("query order status: %v", err)
	}
	_ = env.pool.QueryRow(ctx, `SELECT count(*) FROM payments WHERE order_id = $1`, orderID).Scan(&pays)
	_ = env.pool.QueryRow(ctx, `SELECT count(*) FROM notifications_outbox WHERE payload->>'order_id' = $1`, orderID).Scan(&outbox)
	if status != "READY" || pays != 1 || outbox != 1 {
		t.Fatalf("after non-applied webhooks: status=%s payments=%d outbox=%d, want (READY, 1, 1)", status, pays, outbox)
	}

	// Concurrent duplicate delivery across payment.failed, ORPHAN_ORDER, and UNSUPPORTED_TYPE.
	createDupFail := postOrder(env.router, actors.custToken, "wh-dup-fail", `{"restaurant_id":"`+actors.restaurantID+`","lat":12.97,"lng":77.59,"total":30}`)
	dupFailOrderID, _ := decodeOrderBody(t, createDupFail)["id"].(string)
	dupCases := []struct {
		name        string
		eventID     string
		body        string
		wantPrimary string
	}{
		{
			name:        "concurrent_dup_payment_failed",
			eventID:     "evt_dup_fail_conc",
			body:        fmt.Sprintf(`{"id":"evt_dup_fail_conc","type":"payment.failed","data":{"order_id":"%s"}}`, dupFailOrderID),
			wantPrimary: payments.OutcomePaymentFailed,
		},
		{
			name:        "concurrent_dup_orphan",
			eventID:     "evt_dup_orphan_conc",
			body:        `{"id":"evt_dup_orphan_conc","type":"payment.succeeded","data":{"order_id":"77777777-7777-4777-8777-777777777777","amount":10}}`,
			wantPrimary: payments.OutcomeOrphanOrder,
		},
		{
			name:        "concurrent_dup_unsupported",
			eventID:     "evt_dup_unsup_conc",
			body:        `{"id":"evt_dup_unsup_conc","type":"payment.disputed"}`,
			wantPrimary: payments.OutcomeUnsupportedType,
		},
	}
	for _, tc := range dupCases {
		t.Run(tc.name, func(t *testing.T) {
			const n = 6
			outcomes := make([]string, n)
			codes := make([]int, n)
			start := make(chan struct{})
			var wg sync.WaitGroup
			for i := 0; i < n; i++ {
				wg.Add(1)
				go func(idx int) {
					defer wg.Done()
					<-start
					rec := postSignedWebhook(env.router, testWebhookSecret, testTokenTime.Unix(), tc.body)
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

			primary, dups := 0, 0
			for i := 0; i < n; i++ {
				if codes[i] != http.StatusOK {
					t.Fatalf("call %d status = %d, want 200", i, codes[i])
				}
				switch outcomes[i] {
				case tc.wantPrimary:
					primary++
				case payments.OutcomeDuplicate:
					dups++
				default:
					t.Fatalf("call %d outcome = %q, want %s or DUPLICATE", i, outcomes[i], tc.wantPrimary)
				}
			}
			if primary != 1 || dups != n-1 {
				t.Fatalf("outcomes = (%d %s, %d DUPLICATE), want (1, %d)", primary, tc.wantPrimary, dups, n-1)
			}

			var evOutcome string
			var dupCount int
			if err := env.pool.QueryRow(ctx, `SELECT outcome, duplicate_count FROM webhook_events WHERE event_id = $1`, tc.eventID).Scan(&evOutcome, &dupCount); err != nil {
				t.Fatalf("query webhook_events: %v", err)
			}
			if evOutcome != tc.wantPrimary || dupCount != n-1 {
				t.Fatalf("webhook_events = (%s, %d), want (%s, %d)", evOutcome, dupCount, tc.wantPrimary, n-1)
			}
		})
	}
}
