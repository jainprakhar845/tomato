package support

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	migrations "github.com/jainprakhar845/tomato/db/migrations"
	"github.com/jainprakhar845/tomato/internal/auth"
	"github.com/jainprakhar845/tomato/internal/platform/clock"
	"github.com/jainprakhar845/tomato/internal/platform/postgres"
	"github.com/jainprakhar845/tomato/internal/platform/redis"
	"github.com/jainprakhar845/tomato/internal/testutil"
	"github.com/jainprakhar845/tomato/internal/types"
)

var supportSchemaSeq atomic.Uint64

func newMigratedPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	base := testutil.DB(t)
	dsn := os.Getenv("TOMATO_TEST_DATABASE_URL")
	schema := fmt.Sprintf("support_test_%d_%d", os.Getpid(), supportSchemaSeq.Add(1))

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
	return pool
}

type fakeOrderStore struct {
	order         OrderSnapshot
	orderErr      error
	assignment    AssignmentSnapshot
	assignmentErr error
	gotID         string
	gotKey        string
	gotCustomerID string
}

func (f *fakeOrderStore) GetOrderByID(_ context.Context, orderID, customerID string) (OrderSnapshot, error) {
	f.gotID = orderID
	f.gotCustomerID = customerID
	return f.order, f.orderErr
}

func (f *fakeOrderStore) GetOrderByIdempotencyKey(_ context.Context, key, customerID string) (OrderSnapshot, error) {
	f.gotKey = key
	f.gotCustomerID = customerID
	return f.order, f.orderErr
}

func (f *fakeOrderStore) GetAssignment(_ context.Context, _, _ string) (AssignmentSnapshot, error) {
	return f.assignment, f.assignmentErr
}

type fakePositions struct {
	pos   RiderPosition
	found bool
	err   error
	calls int
}

func (f *fakePositions) GetRiderPos(_ context.Context, _ string) (RiderPosition, bool, error) {
	f.calls++
	return f.pos, f.found, f.err
}

func TestNormalizeQuery(t *testing.T) {
	const upperUUID = "11111111-2222-3333-4444-555555555555"
	tests := []struct {
		name     string
		orderRef string
		question string
		wantRef  string
		wantKind RefKind
		wantInt  Intent
		wantErr  error
	}{
		{
			name:     "where is my order uuid canonicalized",
			orderRef: "  " + strings.ToUpper("abcdefab-1234-5678-9abc-def012345678") + "  ",
			question: "  WHERE'S   my order?! ",
			wantRef:  "abcdefab-1234-5678-9abc-def012345678",
			wantKind: RefUUID,
			wantInt:  IntentWhereIsOrder,
		},
		{
			name:     "why late takes precedence over where and rider",
			orderRef: "idem-key-123",
			question: "Where is my rider and why is my order delayed??",
			wantRef:  "idem-key-123",
			wantKind: RefIdempotencyKey,
			wantInt:  IntentWhyLate,
		},
		{
			name:     "rider contact takes precedence over where",
			orderRef: upperUUID,
			question: "Where can I call the rider number?",
			wantRef:  upperUUID,
			wantKind: RefUUID,
			wantInt:  IntentRiderContact,
		},
		{
			name:     "unknown question falls back cleanly",
			orderRef: "key-abc",
			question: "hello there!!!",
			wantRef:  "key-abc",
			wantKind: RefIdempotencyKey,
			wantInt:  IntentUnknown,
		},
		{
			name:     "curly apostrophe folded",
			orderRef: "key-1",
			question: "What’s the ETA?",
			wantRef:  "key-1",
			wantKind: RefIdempotencyKey,
			wantInt:  IntentWhyLate,
		},
		{
			name:     "missing order id",
			orderRef: "   ",
			question: "where is my order?",
			wantErr:  ErrValidation,
		},
		{
			name:     "missing question",
			orderRef: upperUUID,
			question: "  ",
			wantErr:  ErrValidation,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := NormalizeQuery(tc.orderRef, tc.question)
			if tc.wantErr != nil {
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("NormalizeQuery err = %v, want %v", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("NormalizeQuery unexpected err: %v", err)
			}
			if got.OrderRef != tc.wantRef || got.RefKind != tc.wantKind || got.Intent != tc.wantInt {
				t.Fatalf("NormalizeQuery = %+v, want ref=%q kind=%s intent=%s", got, tc.wantRef, tc.wantKind, tc.wantInt)
			}
		})
	}
}

func TestGetDelayCause_AllRules(t *testing.T) {
	now := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
	svc := NewService(&fakeOrderStore{}, nil).WithRiderOffline(60 * time.Second)
	aid := "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
	active := &AssignmentSnapshot{ID: aid, RiderID: "rrrrrrrr-rrrr-rrrr-rrrr-rrrrrrrrrrrr", Status: "ACTIVE"}
	freshPos := RiderPosition{Lat: 12.97, Lng: 77.59, TS: now.Add(-60 * time.Second).UnixMilli()} // exact boundary is fresh
	stalePos := RiderPosition{Lat: 12.97, Lng: 77.59, TS: now.Add(-61 * time.Second).UnixMilli()}

	tests := []struct {
		name   string
		status types.OrderStatus
		assign *AssignmentSnapshot
		pos    RiderPosition
		hasPos bool
		want   string
	}{
		{"delivered terminal", types.StatusDelivered, nil, RiderPosition{}, false, DelayNone},
		{"cancelled terminal", types.StatusCancelled, nil, RiderPosition{}, false, DelayNone},
		{"placed payment pending", types.StatusPlaced, nil, RiderPosition{}, false, DelayPaymentPending},
		{"accepted kitchen slow", types.StatusAccepted, nil, RiderPosition{}, false, DelayKitchenSlow},
		{"ready unassigned waiting for rider", types.StatusReady, nil, RiderPosition{}, false, DelayWaitingForRider},
		{"ready assigned no pos rider offline", types.StatusReady, active, RiderPosition{}, false, DelayRiderOffline},
		{"ready assigned stale pos rider offline", types.StatusReady, active, stalePos, true, DelayRiderOffline},
		{"ready assigned fresh pos boundary", types.StatusReady, active, freshPos, true, DelayNotDelivered},
		{"picked up no pos unreachable", types.StatusPickedUp, active, RiderPosition{}, false, DelayRiderUnreachablePostPickup},
		{"picked up stale pos unreachable", types.StatusPickedUp, active, stalePos, true, DelayRiderUnreachablePostPickup},
		{"picked up fresh pos not delivered", types.StatusPickedUp, active, freshPos, true, DelayNotDelivered},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := svc.getDelayCause(OrderSnapshot{Status: tc.status}, tc.assign, tc.pos, tc.hasPos, now)
			if got != tc.want {
				t.Fatalf("getDelayCause = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestService_Ask_UnitGroundingAndErrors(t *testing.T) {
	now := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
	cust := auth.Principal{ID: "cccccccc-cccc-cccc-cccc-cccccccccccc", Role: auth.RoleCustomer, CityID: "city-1"}
	admin := auth.Principal{ID: auth.AdminSubjectID, Role: auth.RoleAdmin}

	t.Run("non customer or admin forbidden", func(t *testing.T) {
		svc := NewService(&fakeOrderStore{}, nil)
		_, err := svc.Ask(context.Background(), auth.Principal{ID: "r1", Role: auth.RoleRider}, AskInput{
			OrderID:  "ord-1",
			Question: "where is my order?",
		})
		if !errors.Is(err, ErrForbidden) {
			t.Fatalf("err = %v, want ErrForbidden", err)
		}
	})

	t.Run("unknown order returns explicit no data found without reading pos", func(t *testing.T) {
		pos := &fakePositions{}
		svc := NewService(&fakeOrderStore{orderErr: ErrOrderNotFound}, pos).WithClock(clock.NewFake(now))
		res, err := svc.Ask(context.Background(), cust, AskInput{
			OrderID:  "missing-key",
			Question: "where is my order?",
		})
		if err != nil {
			t.Fatalf("Ask err = %v", err)
		}
		if !strings.Contains(strings.ToLower(res.Answer), "no data found") {
			t.Fatalf("answer = %q, want 'no data found'", res.Answer)
		}
		if res.DelayReason != DelayNone {
			t.Fatalf("delay_reason = %q, want empty", res.DelayReason)
		}
		if pos.calls != 0 {
			t.Fatalf("pos.calls = %d, want 0", pos.calls)
		}
	})

	t.Run("ambiguous idempotency key for admin asks for order ID", func(t *testing.T) {
		svc := NewService(&fakeOrderStore{orderErr: ErrAmbiguousIdempotencyKey}, nil)
		res, err := svc.Ask(context.Background(), admin, AskInput{
			OrderID:  "shared-key",
			Question: "why is it late?",
		})
		if err != nil {
			t.Fatalf("Ask err = %v", err)
		}
		if !strings.Contains(strings.ToLower(res.Answer), "multiple orders") {
			t.Fatalf("answer = %q, want multiple orders message", res.Answer)
		}
		if res.DelayReason != DelayNone {
			t.Fatalf("delay_reason = %q, want empty", res.DelayReason)
		}
	})

	t.Run("picked up with no pos never fabricates location and shows rider phone", func(t *testing.T) {
		aid := "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
		phone := "+91-9876543210"
		pickedAt := now.Add(-2 * time.Minute)
		st := &fakeOrderStore{
			order: OrderSnapshot{
				ID:                 "11111111-1111-1111-1111-111111111111",
				CustomerID:         cust.ID,
				Status:             types.StatusPickedUp,
				ActiveAssignmentID: &aid,
				PlacedAt:           now.Add(-15 * time.Minute),
				PickedUpAt:         &pickedAt,
			},
			assignment: AssignmentSnapshot{
				ID:         aid,
				OrderID:    "11111111-1111-1111-1111-111111111111",
				RiderID:    "rrrrrrrr-rrrr-rrrr-rrrr-rrrrrrrrrrrr",
				Status:     "ACTIVE",
				RiderPhone: &phone,
			},
		}
		svc := NewService(st, &fakePositions{found: false}).WithClock(clock.NewFake(now))
		res, err := svc.Ask(context.Background(), cust, AskInput{
			OrderID:  "11111111-1111-1111-1111-111111111111",
			Question: "where is my order?",
		})
		if err != nil {
			t.Fatalf("Ask err = %v", err)
		}
		if res.DelayReason != DelayRiderUnreachablePostPickup {
			t.Fatalf("delay_reason = %q, want %q", res.DelayReason, DelayRiderUnreachablePostPickup)
		}
		if !strings.Contains(res.Answer, phone) {
			t.Fatalf("answer = %q, want rider phone %q", res.Answer, phone)
		}
		if !strings.Contains(res.Answer, "No rider location data is available yet.") {
			t.Fatalf("answer = %q, want explicit missing-location message", res.Answer)
		}
		if st.gotCustomerID != cust.ID {
			t.Fatalf("store customerID = %q, want %q", st.gotCustomerID, cust.ID)
		}
	})

	t.Run("unknown intent still grounds answer in tool data", func(t *testing.T) {
		cancelReason := types.CancelPaymentFailed
		cancelledAt := now.Add(-1 * time.Minute)
		st := &fakeOrderStore{
			order: OrderSnapshot{
				ID:           "22222222-2222-2222-2222-222222222222",
				CustomerID:   cust.ID,
				Status:       types.StatusCancelled,
				CancelReason: &cancelReason,
				PlacedAt:     now.Add(-5 * time.Minute),
				CancelledAt:  &cancelledAt,
			},
		}
		svc := NewService(st, nil).WithClock(clock.NewFake(now))
		res, err := svc.Ask(context.Background(), cust, AskInput{
			OrderID:  "22222222-2222-2222-2222-222222222222",
			Question: "ping pong?",
		})
		if err != nil {
			t.Fatalf("Ask err = %v", err)
		}
		if !strings.Contains(res.Answer, "CANCELLED") || !strings.Contains(res.Answer, "PAYMENT_FAILED") {
			t.Fatalf("answer = %q, want CANCELLED and PAYMENT_FAILED", res.Answer)
		}
		if res.DelayReason != DelayNone {
			t.Fatalf("delay_reason = %q, want empty", res.DelayReason)
		}
	})

	t.Run("delivered order never exposes rider phone even on contact question or stale active assignment", func(t *testing.T) {
		aid := "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
		phone := "+91-9876543210"
		deliveredAt := now.Add(-1 * time.Minute)
		st := &fakeOrderStore{
			order: OrderSnapshot{
				ID:                 "33333333-3333-3333-3333-333333333333",
				CustomerID:         cust.ID,
				Status:             types.StatusDelivered,
				ActiveAssignmentID: &aid,
				PlacedAt:           now.Add(-20 * time.Minute),
				DeliveredAt:        &deliveredAt,
			},
			assignment: AssignmentSnapshot{
				ID:         aid,
				OrderID:    "33333333-3333-3333-3333-333333333333",
				RiderID:    "rrrrrrrr-rrrr-rrrr-rrrr-rrrrrrrrrrrr",
				Status:     "ACTIVE",
				RiderPhone: &phone,
			},
		}
		svc := NewService(st, &fakePositions{found: true, pos: RiderPosition{Lat: 12.97, Lng: 77.59, TS: now.UnixMilli()}}).
			WithClock(clock.NewFake(now))
		for _, caller := range []auth.Principal{cust, admin} {
			res, err := svc.Ask(context.Background(), caller, AskInput{
				OrderID:  "33333333-3333-3333-3333-333333333333",
				Question: "what is the rider phone number?",
			})
			if err != nil {
				t.Fatalf("Ask err = %v", err)
			}
			if strings.Contains(res.Answer, phone) || strings.Contains(res.Answer, "Rider phone:") {
				t.Fatalf("delivered order leaked rider phone to %s: %q", caller.Role, res.Answer)
			}
		}
	})
}

func TestService_Ask_Integration(t *testing.T) {
	pool := newMigratedPool(t)
	rdb := testutil.Redis(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	var cityID, custA, custB, restID, riderID string
	if err := pool.QueryRow(ctx, `INSERT INTO cities (name) VALUES ('SupportCity') RETURNING id`).Scan(&cityID); err != nil {
		t.Fatalf("seed city: %v", err)
	}
	if err := pool.QueryRow(ctx, `INSERT INTO customers (city_id, name) VALUES ($1, 'A') RETURNING id`, cityID).Scan(&custA); err != nil {
		t.Fatalf("seed custA: %v", err)
	}
	if err := pool.QueryRow(ctx, `INSERT INTO customers (city_id, name) VALUES ($1, 'B') RETURNING id`, cityID).Scan(&custB); err != nil {
		t.Fatalf("seed custB: %v", err)
	}
	if err := pool.QueryRow(ctx, `INSERT INTO restaurants (city_id, name, lat, lng) VALUES ($1, 'Rest', 12.97, 77.59) RETURNING id`, cityID).Scan(&restID); err != nil {
		t.Fatalf("seed rest: %v", err)
	}
	const riderPhone = "+91-9000012345"
	if err := pool.QueryRow(ctx, `INSERT INTO riders (city_id, capacity, is_online, phone) VALUES ($1, 2, true, $2) RETURNING id`, cityID, riderPhone).Scan(&riderID); err != nil {
		t.Fatalf("seed rider: %v", err)
	}
	t.Cleanup(func() {
		cleanCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = rdb.Del(cleanCtx, redis.PosKey(riderID), redis.PingKey(riderID)).Err()
		_ = rdb.ZRem(cleanCtx, redis.GeoRidersKey(cityID), riderID).Err()
	})

	insertOrder := func(customerID, idemKey, status string) string {
		var orderID string
		err := pool.QueryRow(ctx, `
INSERT INTO orders (
	city_id, restaurant_id, customer_id, idempotency_key, request_hash,
	status, total, delivery_lat, delivery_lng, payment_due_at
) VALUES ($1, $2, $3, $4, 'hash', $5, 250, 12.98, 77.60, now() + interval '15 min')
RETURNING id`, cityID, restID, customerID, idemKey, status).Scan(&orderID)
		if err != nil {
			t.Fatalf("insert order %s: %v", idemKey, err)
		}
		return orderID
	}

	now := time.Now().UTC()
	locStore := redis.NewRiderLocationStore(rdb).WithPingTTL(60 * time.Second)
	trackStore := redis.NewTrackingStore(rdb)
	svc := NewService(NewStore(pool), NewRedisPositionReader(trackStore)).
		WithRiderOffline(60 * time.Second).
		WithClock(clock.NewFake(now))

	principalA := auth.Principal{ID: custA, Role: auth.RoleCustomer, CityID: cityID}
	principalB := auth.Principal{ID: custB, Role: auth.RoleCustomer, CityID: cityID}
	admin := auth.Principal{ID: auth.AdminSubjectID, Role: auth.RoleAdmin}

	// 1. State progression changes the answer and admin delay_reason.
	orderID := insertOrder(custA, "idem-a-1", "PLACED")
	res, err := svc.Ask(ctx, admin, AskInput{OrderID: orderID, Question: "why is it late?"})
	if err != nil {
		t.Fatalf("PLACED ask: %v", err)
	}
	if res.DelayReason != DelayPaymentPending || !strings.Contains(res.Answer, "PLACED") {
		t.Fatalf("PLACED = %+v", res)
	}

	if _, err := pool.Exec(ctx, `UPDATE orders SET status = 'ACCEPTED', accepted_at = now() WHERE id = $1`, orderID); err != nil {
		t.Fatalf("update ACCEPTED: %v", err)
	}
	res, err = svc.Ask(ctx, principalA, AskInput{OrderID: "idem-a-1", Question: "where is my order?"})
	if err != nil {
		t.Fatalf("ACCEPTED ask by key: %v", err)
	}
	if res.DelayReason != DelayKitchenSlow || !strings.Contains(res.Answer, "ACCEPTED") {
		t.Fatalf("ACCEPTED = %+v", res)
	}

	if _, err := pool.Exec(ctx, `UPDATE orders SET status = 'READY', ready_at = now() WHERE id = $1`, orderID); err != nil {
		t.Fatalf("update READY: %v", err)
	}
	res, err = svc.Ask(ctx, admin, AskInput{OrderID: orderID, Question: "why is it late?"})
	if err != nil {
		t.Fatalf("READY unassigned ask: %v", err)
	}
	if res.DelayReason != DelayWaitingForRider {
		t.Fatalf("READY unassigned = %+v", res)
	}

	// Assign rider without any ping -> rider_offline.
	var assignID string
	if err := pool.QueryRow(ctx, `
INSERT INTO assignments (order_id, rider_id, fencing_token, status, lease_expires_at)
VALUES ($1, $2, 1, 'ACTIVE', now() + interval '10 min') RETURNING id`, orderID, riderID).Scan(&assignID); err != nil {
		t.Fatalf("insert assignment: %v", err)
	}
	if _, err := pool.Exec(ctx, `UPDATE orders SET active_assignment_id = $2, fencing_token = 1 WHERE id = $1`, orderID, assignID); err != nil {
		t.Fatalf("link assignment: %v", err)
	}
	res, err = svc.Ask(ctx, admin, AskInput{OrderID: orderID, Question: "why is it late?"})
	if err != nil {
		t.Fatalf("READY no-ping ask: %v", err)
	}
	if res.DelayReason != DelayRiderOffline || !strings.Contains(res.Answer, "No rider location data is available yet.") {
		t.Fatalf("READY no-ping = %+v", res)
	}

	// Record a stale ping and move to PICKED_UP -> rider_unreachable_post_pickup + rider phone.
	if _, err := locStore.RecordPing(ctx, cityID, riderID, 12.971234, 77.594321, now.Add(-120*time.Second)); err != nil {
		t.Fatalf("record stale ping: %v", err)
	}
	if _, err := pool.Exec(ctx, `UPDATE orders SET status = 'PICKED_UP', picked_up_at = now() WHERE id = $1`, orderID); err != nil {
		t.Fatalf("update PICKED_UP: %v", err)
	}
	res, err = svc.Ask(ctx, principalA, AskInput{OrderID: orderID, Question: "where is my order?"})
	if err != nil {
		t.Fatalf("PICKED_UP stale ask: %v", err)
	}
	if res.DelayReason != DelayRiderUnreachablePostPickup || !strings.Contains(res.Answer, riderPhone) || !strings.Contains(res.Answer, "12.971234") {
		t.Fatalf("PICKED_UP stale = %+v", res)
	}

	// Record a fresh ping -> not_delivered.
	if _, err := locStore.RecordPing(ctx, cityID, riderID, 12.975555, 77.596666, now.Add(-5*time.Second)); err != nil {
		t.Fatalf("record fresh ping: %v", err)
	}
	res, err = svc.Ask(ctx, admin, AskInput{OrderID: orderID, Question: "why is it late?"})
	if err != nil {
		t.Fatalf("PICKED_UP fresh ask: %v", err)
	}
	if res.DelayReason != DelayNotDelivered || !strings.Contains(res.Answer, "12.975555") {
		t.Fatalf("PICKED_UP fresh = %+v", res)
	}

	// DELIVERED -> terminal, no delay reason.
	if _, err := pool.Exec(ctx, `UPDATE assignments SET status = 'COMPLETED', ended_at = now() WHERE id = $1`, assignID); err != nil {
		t.Fatalf("complete assignment: %v", err)
	}
	if _, err := pool.Exec(ctx, `UPDATE orders SET status = 'DELIVERED', delivered_at = now() WHERE id = $1`, orderID); err != nil {
		t.Fatalf("update DELIVERED: %v", err)
	}
	res, err = svc.Ask(ctx, admin, AskInput{OrderID: orderID, Question: "why is it late?"})
	if err != nil {
		t.Fatalf("DELIVERED ask: %v", err)
	}
	if res.DelayReason != DelayNone || !strings.Contains(res.Answer, "DELIVERED") {
		t.Fatalf("DELIVERED = %+v", res)
	}
	if strings.Contains(res.Answer, riderPhone) || strings.Contains(res.Answer, "Rider phone:") {
		t.Fatalf("DELIVERED leaked rider phone: %+v", res)
	}
	for _, caller := range []auth.Principal{principalA, admin} {
		res, err = svc.Ask(ctx, caller, AskInput{OrderID: orderID, Question: "what is the rider phone number?"})
		if err != nil {
			t.Fatalf("DELIVERED contact ask (%s): %v", caller.Role, err)
		}
		if strings.Contains(res.Answer, riderPhone) || strings.Contains(res.Answer, "Rider phone:") {
			t.Fatalf("DELIVERED contact ask (%s) leaked rider phone: %+v", caller.Role, res)
		}
	}

	// 2. Customer B cannot look up Customer A's order by UUID or idempotency key.
	for _, ref := range []string{orderID, "idem-a-1"} {
		res, err = svc.Ask(ctx, principalB, AskInput{OrderID: ref, Question: "where is my order?"})
		if err != nil {
			t.Fatalf("cross-customer ask(%s): %v", ref, err)
		}
		if !strings.Contains(strings.ToLower(res.Answer), "no data found") || res.DelayReason != DelayNone {
			t.Fatalf("cross-customer leak for %s: %+v", ref, res)
		}
	}

	// 3. Same idempotency key used by two different customers: scoped for each customer, ambiguous for admin.
	orderSharedA := insertOrder(custA, "shared-key", "PLACED")
	orderSharedB := insertOrder(custB, "shared-key", "ACCEPTED")
	resA, err := svc.Ask(ctx, principalA, AskInput{OrderID: "shared-key", Question: "where is my order?"})
	if err != nil || !strings.Contains(resA.Answer, orderSharedA) || resA.DelayReason != DelayPaymentPending {
		t.Fatalf("custA shared-key = %+v err=%v", resA, err)
	}
	resB, err := svc.Ask(ctx, principalB, AskInput{OrderID: "shared-key", Question: "where is my order?"})
	if err != nil || !strings.Contains(resB.Answer, orderSharedB) || resB.DelayReason != DelayKitchenSlow {
		t.Fatalf("custB shared-key = %+v err=%v", resB, err)
	}
	resAdmin, err := svc.Ask(ctx, admin, AskInput{OrderID: "shared-key", Question: "why is it late?"})
	if err != nil || !strings.Contains(strings.ToLower(resAdmin.Answer), "multiple orders") || resAdmin.DelayReason != DelayNone {
		t.Fatalf("admin shared-key = %+v err=%v", resAdmin, err)
	}
}
