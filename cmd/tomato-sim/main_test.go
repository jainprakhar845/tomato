package main

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	migrations "github.com/jainprakhar845/tomato/db/migrations"
	"github.com/jainprakhar845/tomato/internal/platform/postgres"
	"github.com/jainprakhar845/tomato/internal/testutil"
)

func TestRun_InvalidArgsAndUnreachableDeps(t *testing.T) {
	t.Setenv("DATABASE_URL", "")

	cases := []struct {
		name     string
		args     []string
		wantCode int
		wantErr  string
	}{
		{
			name:     "help exits zero",
			args:     []string{"-h"},
			wantCode: 0,
		},
		{
			name:     "missing database url",
			args:     []string{"--base-url", "http://127.0.0.1:8080"},
			wantCode: 2,
			wantErr:  "--database-url",
		},
		{
			name:     "bad base url scheme",
			args:     []string{"--base-url", "ftp://127.0.0.1:8080", "--database-url", "postgres://x"},
			wantCode: 2,
			wantErr:  "--base-url",
		},
		{
			name:     "non-positive orders",
			args:     []string{"--database-url", "postgres://x", "--orders", "0"},
			wantCode: 2,
			wantErr:  "--orders",
		},
		{
			name:     "non-positive riders",
			args:     []string{"--database-url", "postgres://x", "--riders", "0"},
			wantCode: 2,
			wantErr:  "--riders",
		},
		{
			name:     "non-positive rider capacity",
			args:     []string{"--database-url", "postgres://x", "--rider-capacity", "0"},
			wantCode: 2,
			wantErr:  "--rider-capacity",
		},
		{
			name:     "invalid latitude",
			args:     []string{"--database-url", "postgres://x", "--lat", "91"},
			wantCode: 2,
			wantErr:  "--lat",
		},
		{
			name:     "invalid longitude",
			args:     []string{"--database-url", "postgres://x", "--lng", "-181"},
			wantCode: 2,
			wantErr:  "--lng",
		},
		{
			name:     "step max below min",
			args:     []string{"--database-url", "postgres://x", "--step-min-m", "200", "--step-max-m", "100"},
			wantCode: 2,
			wantErr:  "--step-max-m",
		},
		{
			name:     "non-positive ping interval",
			args:     []string{"--database-url", "postgres://x", "--ping-interval", "0s"},
			wantCode: 2,
			wantErr:  "--ping-interval",
		},
		{
			name:     "non-positive max walk km",
			args:     []string{"--database-url", "postgres://x", "--max-walk-km", "0"},
			wantCode: 2,
			wantErr:  "--max-walk-km",
		},
		{
			name:     "non-positive timeout",
			args:     []string{"--database-url", "postgres://x", "--timeout", "0s"},
			wantCode: 2,
			wantErr:  "--timeout",
		},
		{
			name:     "empty webhook secret",
			args:     []string{"--database-url", "postgres://x", "--webhook-secret", ""},
			wantCode: 2,
			wantErr:  "--webhook-secret",
		},
		{
			name:     "unexpected positional argument",
			args:     []string{"--database-url", "postgres://x", "extra"},
			wantCode: 2,
			wantErr:  "positional",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			code := run(tc.args, &stdout, &stderr)
			if code != tc.wantCode {
				t.Fatalf("exit code = %d, want %d; stdout=%q stderr=%q", code, tc.wantCode, stdout.String(), stderr.String())
			}
			if tc.wantErr != "" && !strings.Contains(stderr.String(), tc.wantErr) {
				t.Fatalf("stderr = %q, want substring %q", stderr.String(), tc.wantErr)
			}
		})
	}

	t.Run("unreachable healthz fails", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		code := run([]string{
			"--base-url", "http://127.0.0.1:1",
			"--database-url", "postgres://tomato:tomato@127.0.0.1:1/tomato?sslmode=disable&connect_timeout=1",
			"--timeout", "3s",
		}, &stdout, &stderr)
		if code != 1 || !strings.Contains(stderr.String(), "health check failed") {
			t.Fatalf("code=%d stderr=%q, want 1 with health check failed", code, stderr.String())
		}
	})

	t.Run("non-empty healthz fails", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("unexpected"))
		}))
		defer srv.Close()
		var stdout, stderr bytes.Buffer
		code := run([]string{
			"--base-url", srv.URL,
			"--database-url", "postgres://tomato:tomato@127.0.0.1:1/tomato?sslmode=disable&connect_timeout=1",
			"--timeout", "3s",
		}, &stdout, &stderr)
		if code != 1 || !strings.Contains(stderr.String(), "health check failed") {
			t.Fatalf("code=%d stderr=%q, want 1 with health check failed", code, stderr.String())
		}
	})

	t.Run("unreachable postgres fails fast", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		}))
		defer srv.Close()
		var stdout, stderr bytes.Buffer
		code := run([]string{
			"--base-url", srv.URL,
			"--database-url", "postgres://tomato:tomato@127.0.0.1:1/tomato?sslmode=disable&connect_timeout=1",
			"--timeout", "5s",
		}, &stdout, &stderr)
		if code != 1 || !strings.Contains(stderr.String(), "postgres:") {
			t.Fatalf("code=%d stderr=%q, want 1 with postgres error", code, stderr.String())
		}
	})
}

func TestNextWalkStep_BoundsMotionAndDeterminism(t *testing.T) {
	center := coords{Lat: 12.9716, Lng: 77.5946}
	const (
		maxWalkKm = 6.0
		stepMinM  = 100.0
		stepMaxM  = 300.0
		steps     = 10000
	)

	runWalk := func(seed int64) ([]coords, float64) {
		rng := rand.New(rand.NewSource(seed))
		pos := center
		path := make([]coords, 0, steps)
		var maxDist float64
		for i := 0; i < steps; i++ {
			next := nextWalkStep(pos, center, maxWalkKm, stepMinM, stepMaxM, rng)
			step := haversineMeters(pos, next)
			if math.IsNaN(next.Lat) || math.IsNaN(next.Lng) || next.Lat < -90 || next.Lat > 90 || next.Lng < -180 || next.Lng > 180 {
				t.Fatalf("step %d invalid coords: %+v", i, next)
			}
			if step < stepMinM-1.0 || step > stepMaxM+1.0 {
				t.Fatalf("step %d distance = %.3fm, want in [%.1f, %.1f]", i, step, stepMinM, stepMaxM)
			}
			fromCenter := haversineMeters(center, next)
			if fromCenter > maxWalkKm*1000.0+1e-6 {
				t.Fatalf("step %d escaped maxWalkKm: dist=%.3fm > %.3fm", i, fromCenter, maxWalkKm*1000.0)
			}
			if fromCenter > maxDist {
				maxDist = fromCenter
			}
			pos = next
			path = append(path, next)
		}
		return path, maxDist
	}

	pathA, maxDist := runWalk(42)
	pathB, _ := runWalk(42)
	for i := range pathA {
		if pathA[i] != pathB[i] {
			t.Fatalf("walk not deterministic at step %d: %+v vs %+v", i, pathA[i], pathB[i])
		}
	}
	if maxDist < 1000.0 {
		t.Fatalf("random walk barely moved from center: maxDist=%.1fm", maxDist)
	}
}

func TestParseAndFormatCents(t *testing.T) {
	cases := []struct {
		text string
		want int64
	}{
		{"0", 0},
		{"0.00", 0},
		{"125.5", 12550},
		{"125.50", 12550},
		{"399.00", 39900},
		{"249.75", 24975},
		{"-10.25", -1025},
	}
	for _, tc := range cases {
		got, err := parseCentsText(tc.text)
		if err != nil {
			t.Fatalf("parseCentsText(%q) error: %v", tc.text, err)
		}
		if got != tc.want {
			t.Fatalf("parseCentsText(%q) = %d, want %d", tc.text, got, tc.want)
		}
	}
	if formatCents(24975) != "249.75" || formatCents(0) != "0.00" || formatCents(-1025) != "-10.25" {
		t.Fatalf("unexpected formatCents output")
	}
	if _, err := parseCentsText("12.345"); err == nil {
		t.Fatal("expected error for 3 decimal places")
	}
}

func openIsolatedMigratedPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	base := testutil.DB(t)
	raw := os.Getenv("TOMATO_TEST_DATABASE_URL")
	u, err := url.Parse(raw)
	if err != nil || u.Scheme == "" {
		t.Fatalf("TOMATO_TEST_DATABASE_URL must be a postgres:// URL, got %q", raw)
	}
	schema := fmt.Sprintf("sim_verify_test_%d_%d", os.Getpid(), time.Now().UnixNano())
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if _, err := base.Exec(ctx, "CREATE SCHEMA "+pgx.Identifier{schema}.Sanitize()); err != nil {
		t.Fatalf("create schema %s: %v", schema, err)
	}
	t.Cleanup(func() {
		dropCtx, c := context.WithTimeout(context.Background(), 10*time.Second)
		defer c()
		if _, err := base.Exec(dropCtx, "DROP SCHEMA "+pgx.Identifier{schema}.Sanitize()+" CASCADE"); err != nil {
			t.Logf("drop schema %s: %v", schema, err)
		}
	})
	q := u.Query()
	q.Set("search_path", schema)
	u.RawQuery = q.Encode()

	pool, err := postgres.NewPool(ctx, u.String())
	if err != nil {
		t.Fatalf("open isolated pool: %v", err)
	}
	t.Cleanup(pool.Close)
	if err := postgres.Migrate(ctx, pool, migrations.FS); err != nil {
		t.Fatalf("migrate isolated schema: %v", err)
	}
	return pool
}

type validFixture struct {
	cityID       string
	otherCityID  string
	customerID   string
	restaurantID string
	riderID      string
	otherRiderID string
	orderID      string
	offerID      string
	assignmentID string
	eventID      string
	idemKey      string
	simResult    simResult
}

func seedValidFixture(t *testing.T, pool *pgxpool.Pool) validFixture {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var f validFixture
	f.idemKey = "sim-test-order-0000"
	f.eventID = "evt-sim-test-order-0000"
	if err := pool.QueryRow(ctx, `INSERT INTO cities (name) VALUES ('SimCityA') RETURNING id`).Scan(&f.cityID); err != nil {
		t.Fatalf("insert city A: %v", err)
	}
	if err := pool.QueryRow(ctx, `INSERT INTO cities (name) VALUES ('SimCityB') RETURNING id`).Scan(&f.otherCityID); err != nil {
		t.Fatalf("insert city B: %v", err)
	}
	if err := pool.QueryRow(ctx, `INSERT INTO customers (city_id, name) VALUES ($1, 'C1') RETURNING id`, f.cityID).Scan(&f.customerID); err != nil {
		t.Fatalf("insert customer: %v", err)
	}
	if err := pool.QueryRow(ctx, `INSERT INTO restaurants (city_id, name, lat, lng) VALUES ($1, 'R1', 12.97, 77.59) RETURNING id`, f.cityID).Scan(&f.restaurantID); err != nil {
		t.Fatalf("insert restaurant: %v", err)
	}
	if err := pool.QueryRow(ctx, `INSERT INTO riders (city_id, capacity, is_online) VALUES ($1, 1, true) RETURNING id`, f.cityID).Scan(&f.riderID); err != nil {
		t.Fatalf("insert rider: %v", err)
	}
	if err := pool.QueryRow(ctx, `INSERT INTO riders (city_id, capacity, is_online) VALUES ($1, 1, true) RETURNING id`, f.otherCityID).Scan(&f.otherRiderID); err != nil {
		t.Fatalf("insert rider B: %v", err)
	}

	now := time.Now().UTC().Truncate(time.Microsecond)
	if err := pool.QueryRow(ctx, `
INSERT INTO orders (
  city_id, restaurant_id, customer_id, idempotency_key, request_hash,
  status, total, delivery_lat, delivery_lng, payment_due_at,
  fencing_token, placed_at, accepted_at, ready_at, picked_up_at, delivered_at
) VALUES (
  $1, $2, $3, $4, 'hash1',
  'DELIVERED', 251.00, 12.98, 77.60, $5,
  1, $6, $7, $8, $9, $10
) RETURNING id`,
		f.cityID, f.restaurantID, f.customerID, f.idemKey, now.Add(15*time.Minute),
		now, now.Add(time.Second), now.Add(2*time.Second), now.Add(3*time.Second), now.Add(4*time.Second),
	).Scan(&f.orderID); err != nil {
		t.Fatalf("insert order: %v", err)
	}
	if _, err := pool.Exec(ctx, `
INSERT INTO order_items (order_id, seq, item_id, name, qty, unit_price)
VALUES ($1, 0, 'item-1', 'Dosa', 2, 125.50)`, f.orderID); err != nil {
		t.Fatalf("insert order_items: %v", err)
	}
	if _, err := pool.Exec(ctx, `
INSERT INTO dispatch_state (order_id, attempt, next_attempt_at)
VALUES ($1, 0, $2)`, f.orderID, now.Add(2*time.Second)); err != nil {
		t.Fatalf("insert dispatch_state: %v", err)
	}
	if err := pool.QueryRow(ctx, `
INSERT INTO offers (order_id, rider_id, status, created_at, expires_at, accepted_at, ended_at)
VALUES ($1, $2, 'ACCEPTED', $3, $4, $5, $5)
RETURNING id`, f.orderID, f.riderID, now.Add(2*time.Second), now.Add(32*time.Second), now.Add(2500*time.Millisecond)).Scan(&f.offerID); err != nil {
		t.Fatalf("insert offer: %v", err)
	}
	if err := pool.QueryRow(ctx, `
INSERT INTO assignments (order_id, rider_id, fencing_token, status, lease_expires_at, created_at, ended_at)
VALUES ($1, $2, 1, 'COMPLETED', $3, $4, $5)
RETURNING id`, f.orderID, f.riderID, now.Add(15*time.Minute), now.Add(2500*time.Millisecond), now.Add(4*time.Second)).Scan(&f.assignmentID); err != nil {
		t.Fatalf("insert assignment: %v", err)
	}
	if _, err := pool.Exec(ctx, `UPDATE orders SET active_assignment_id = $1 WHERE id = $2`, f.assignmentID, f.orderID); err != nil {
		t.Fatalf("link active_assignment_id: %v", err)
	}
	if _, err := pool.Exec(ctx, `
INSERT INTO webhook_events (event_id, type, order_id, outcome, duplicate_count)
VALUES ($1, 'payment.succeeded', $2, 'APPLIED', 0)`, f.eventID, f.orderID); err != nil {
		t.Fatalf("insert webhook_events: %v", err)
	}
	if _, err := pool.Exec(ctx, `
INSERT INTO payments (event_id, order_id, amount, amount_matches)
VALUES ($1, $2, 251.00, true)`, f.eventID, f.orderID); err != nil {
		t.Fatalf("insert payments: %v", err)
	}
	if _, err := pool.Exec(ctx, `
INSERT INTO notifications_outbox (recipient_type, recipient_id, type, payload)
VALUES ('restaurant', $1, 'RESTAURANT_ORDER_RECEIVED', jsonb_build_object('order_id', $2::text))`,
		f.restaurantID, f.orderID); err != nil {
		t.Fatalf("insert outbox: %v", err)
	}

	f.simResult = simResult{
		RunID:         "testrun",
		CityID:        f.cityID,
		RiderCapacity: 1,
		Riders:        []evalRider{{ID: f.riderID, Capacity: 1}},
		Orders: []*expectedOrder{{
			OrderID:        f.orderID,
			CityID:         f.cityID,
			RestaurantID:   f.restaurantID,
			CustomerID:     f.customerID,
			IdempotencyKey: f.idemKey,
			EventID:        f.eventID,
			TotalCents:     25100,
			ItemCount:      1,
			RiderID:        f.riderID,
		}},
	}
	return f
}

// TestVerifyInvariants_DetectsEveryViolation proves that verifyInvariants is
// not vacuous: a valid baseline passes, and every single injected corruption
// causes the exact corresponding invariant check to fail.
func TestVerifyInvariants_DetectsEveryViolation(t *testing.T) {
	ctx := context.Background()
	basePool := openIsolatedMigratedPool(t)
	base := seedValidFixture(t, basePool)
	if _, err := verifyInvariants(ctx, basePool, base.simResult); err != nil {
		t.Fatalf("valid baseline failed verifyInvariants: %v", err)
	}

	cases := []struct {
		name      string
		wantCheck string
		mutate    func(t *testing.T, pool *pgxpool.Pool, f validFixture)
	}{
		{
			name:      "order left READY globally",
			wantCheck: "no_orders_left_ready_global",
			mutate: func(t *testing.T, pool *pgxpool.Pool, f validFixture) {
				_, err := pool.Exec(ctx, `
INSERT INTO orders (city_id, restaurant_id, customer_id, idempotency_key, request_hash, status, total, delivery_lat, delivery_lng, payment_due_at, accepted_at, ready_at)
VALUES ($1, $2, $3, 'extra-ready', 'h', 'READY', 10.00, 12.97, 77.59, now() + interval '15m', now(), now())`,
					f.cityID, f.restaurantID, f.customerID)
				if err != nil {
					t.Fatalf("mutate: %v", err)
				}
			},
		},
		{
			name:      "run order still PICKED_UP",
			wantCheck: "run_orders_exact",
			mutate: func(t *testing.T, pool *pgxpool.Pool, f validFixture) {
				_, err := pool.Exec(ctx, `UPDATE orders SET status = 'PICKED_UP', delivered_at = NULL WHERE id = $1`, f.orderID)
				if err != nil {
					t.Fatalf("mutate: %v", err)
				}
			},
		},
		{
			name:      "run order total mismatch",
			wantCheck: "run_orders_exact",
			mutate: func(t *testing.T, pool *pgxpool.Pool, f validFixture) {
				_, err := pool.Exec(ctx, `UPDATE orders SET total = 999.00 WHERE id = $1`, f.orderID)
				if err != nil {
					t.Fatalf("mutate: %v", err)
				}
			},
		},
		{
			name:      "run order rider mismatch",
			wantCheck: "run_orders_exact",
			mutate: func(t *testing.T, pool *pgxpool.Pool, f validFixture) {
				f.simResult.Orders[0].RiderID = f.otherRiderID
			},
		},
		{
			name:      "missing dispatch_state row",
			wantCheck: "run_orders_exact",
			mutate: func(t *testing.T, pool *pgxpool.Pool, f validFixture) {
				if _, err := pool.Exec(ctx, `DELETE FROM dispatch_state WHERE order_id = $1`, f.orderID); err != nil {
					t.Fatalf("mutate: %v", err)
				}
			},
		},
		{
			name:      "missing RESTAURANT_ORDER_RECEIVED outbox row",
			wantCheck: "run_orders_exact",
			mutate: func(t *testing.T, pool *pgxpool.Pool, f validFixture) {
				if _, err := pool.Exec(ctx, `DELETE FROM notifications_outbox`); err != nil {
					t.Fatalf("mutate: %v", err)
				}
			},
		},
		{
			name:      "active_assignment_id cleared on DELIVERED order",
			wantCheck: "orders_active_assignment_consistency",
			mutate: func(t *testing.T, pool *pgxpool.Pool, f validFixture) {
				if _, err := pool.Exec(ctx, `UPDATE orders SET active_assignment_id = NULL WHERE id = $1`, f.orderID); err != nil {
					t.Fatalf("mutate: %v", err)
				}
			},
		},
		{
			name:      "duplicate completed assignment on order",
			wantCheck: "orders_active_assignment_consistency",
			mutate: func(t *testing.T, pool *pgxpool.Pool, f validFixture) {
				if _, err := pool.Exec(ctx, `
INSERT INTO assignments (order_id, rider_id, fencing_token, status, lease_expires_at, ended_at)
VALUES ($1, $2, 2, 'COMPLETED', now() + interval '15m', now())`, f.orderID, f.riderID); err != nil {
					t.Fatalf("mutate: %v", err)
				}
			},
		},
		{
			name:      "fencing_token mismatch",
			wantCheck: "orders_active_assignment_consistency",
			mutate: func(t *testing.T, pool *pgxpool.Pool, f validFixture) {
				if _, err := pool.Exec(ctx, `UPDATE orders SET fencing_token = 5 WHERE id = $1`, f.orderID); err != nil {
					t.Fatalf("mutate: %v", err)
				}
			},
		},
		{
			name:      "duplicate fencing_token in assignments",
			wantCheck: "orders_active_assignment_consistency",
			mutate: func(t *testing.T, pool *pgxpool.Pool, f validFixture) {
				if _, err := pool.Exec(ctx, `
INSERT INTO assignments (order_id, rider_id, fencing_token, status, lease_expires_at, ended_at)
VALUES ($1, $2, 1, 'REVOKED', now() + interval '15m', now())`, f.orderID, f.riderID); err != nil {
					t.Fatalf("mutate: %v", err)
				}
			},
		},
		{
			name:      "offered offer on DELIVERED order",
			wantCheck: "terminal_orders_no_active_work",
			mutate: func(t *testing.T, pool *pgxpool.Pool, f validFixture) {
				if _, err := pool.Exec(ctx, `
INSERT INTO offers (order_id, rider_id, status, expires_at)
VALUES ($1, $2, 'OFFERED', now() + interval '30s')`, f.orderID, f.riderID); err != nil {
					t.Fatalf("mutate: %v", err)
				}
			},
		},
		{
			name:      "rider exceeds capacity via ACTIVE + OFFERED",
			wantCheck: "rider_capacity_not_exceeded",
			mutate: func(t *testing.T, pool *pgxpool.Pool, f validFixture) {
				var o1, o2, a1 string
				if err := pool.QueryRow(ctx, `
INSERT INTO orders (city_id, restaurant_id, customer_id, idempotency_key, request_hash, status, total, delivery_lat, delivery_lng, payment_due_at, fencing_token, accepted_at, ready_at)
VALUES ($1, $2, $3, 'cap-1', 'h', 'READY', 10.00, 12.97, 77.59, now() + interval '15m', 1, now(), now()) RETURNING id`,
					f.cityID, f.restaurantID, f.customerID).Scan(&o1); err != nil {
					t.Fatalf("insert o1: %v", err)
				}
				if err := pool.QueryRow(ctx, `
INSERT INTO assignments (order_id, rider_id, fencing_token, status, lease_expires_at)
VALUES ($1, $2, 1, 'ACTIVE', now() + interval '15m') RETURNING id`, o1, f.riderID).Scan(&a1); err != nil {
					t.Fatalf("insert a1: %v", err)
				}
				if _, err := pool.Exec(ctx, `UPDATE orders SET active_assignment_id = $1 WHERE id = $2`, a1, o1); err != nil {
					t.Fatalf("link a1: %v", err)
				}
				if err := pool.QueryRow(ctx, `
INSERT INTO orders (city_id, restaurant_id, customer_id, idempotency_key, request_hash, status, total, delivery_lat, delivery_lng, payment_due_at, fencing_token, accepted_at, ready_at)
VALUES ($1, $2, $3, 'cap-2', 'h', 'READY', 10.00, 12.97, 77.59, now() + interval '15m', 0, now(), now()) RETURNING id`,
					f.cityID, f.restaurantID, f.customerID).Scan(&o2); err != nil {
					t.Fatalf("insert o2: %v", err)
				}
				if _, err := pool.Exec(ctx, `
INSERT INTO offers (order_id, rider_id, status, expires_at)
VALUES ($1, $2, 'OFFERED', now() + interval '30s')`, o2, f.riderID); err != nil {
					t.Fatalf("insert offer o2: %v", err)
				}
			},
		},
		{
			name:      "cross-city offer",
			wantCheck: "cross_city_isolation",
			mutate: func(t *testing.T, pool *pgxpool.Pool, f validFixture) {
				if _, err := pool.Exec(ctx, `
INSERT INTO offers (order_id, rider_id, status, revoke_reason, expires_at, ended_at)
VALUES ($1, $2, 'REVOKED', 'CAPACITY', now() + interval '30s', now())`, f.orderID, f.otherRiderID); err != nil {
					t.Fatalf("mutate: %v", err)
				}
			},
		},
		{
			name:      "revoked offer missing revoke_reason",
			wantCheck: "offer_lifecycle_integrity",
			mutate: func(t *testing.T, pool *pgxpool.Pool, f validFixture) {
				if _, err := pool.Exec(ctx, `
INSERT INTO offers (order_id, rider_id, status, expires_at, ended_at)
VALUES ($1, $2, 'REVOKED', now() + interval '30s', now())`, f.orderID, f.riderID); err != nil {
					t.Fatalf("mutate: %v", err)
				}
			},
		},
		{
			name:      "revoked assignment missing ended_at",
			wantCheck: "assignment_lifecycle_integrity",
			mutate: func(t *testing.T, pool *pgxpool.Pool, f validFixture) {
				if _, err := pool.Exec(ctx, `
INSERT INTO assignments (order_id, rider_id, fencing_token, status, lease_expires_at)
VALUES ($1, $2, 2, 'REVOKED', now() + interval '15m')`, f.orderID, f.riderID); err != nil {
					t.Fatalf("mutate: %v", err)
				}
			},
		},
		{
			name:      "non-monotonic order timestamps",
			wantCheck: "order_timestamp_integrity",
			mutate: func(t *testing.T, pool *pgxpool.Pool, f validFixture) {
				if _, err := pool.Exec(ctx, `UPDATE orders SET delivered_at = picked_up_at - interval '1s' WHERE id = $1`, f.orderID); err != nil {
					t.Fatalf("mutate: %v", err)
				}
			},
		},
		{
			name:      "amount_matches disagrees with amount = total",
			wantCheck: "payment_webhook_integrity",
			mutate: func(t *testing.T, pool *pgxpool.Pool, f validFixture) {
				if _, err := pool.Exec(ctx, `UPDATE payments SET amount_matches = false WHERE event_id = $1`, f.eventID); err != nil {
					t.Fatalf("mutate: %v", err)
				}
			},
		},
		{
			name:      "APPLIED webhook without payment row",
			wantCheck: "payment_webhook_integrity",
			mutate: func(t *testing.T, pool *pgxpool.Pool, f validFixture) {
				if _, err := pool.Exec(ctx, `
INSERT INTO webhook_events (event_id, type, order_id, outcome)
VALUES ('evt-orphan-applied', 'payment.succeeded', $1, 'APPLIED')`, f.orderID); err != nil {
					t.Fatalf("mutate: %v", err)
				}
			},
		},
		{
			name:      "negative duplicate_count on webhook_events",
			wantCheck: "payment_webhook_integrity",
			mutate: func(t *testing.T, pool *pgxpool.Pool, f validFixture) {
				if _, err := pool.Exec(ctx, `UPDATE webhook_events SET duplicate_count = -1 WHERE event_id = $1`, f.eventID); err != nil {
					t.Fatalf("mutate: %v", err)
				}
			},
		},
		{
			name:      "missing partial unique index",
			wantCheck: "schema_constraints_present",
			mutate: func(t *testing.T, pool *pgxpool.Pool, _ validFixture) {
				if _, err := pool.Exec(ctx, `DROP INDEX one_active_assignment_per_order`); err != nil {
					t.Fatalf("mutate: %v", err)
				}
			},
		},
		{
			name:      "run rider capacity mismatch",
			wantCheck: "run_riders_exact",
			mutate: func(t *testing.T, pool *pgxpool.Pool, f validFixture) {
				if _, err := pool.Exec(ctx, `UPDATE riders SET capacity = 5 WHERE id = $1`, f.riderID); err != nil {
					t.Fatalf("mutate: %v", err)
				}
			},
		},
		{
			name:      "ACTIVE assignment and OFFERED offer simultaneously",
			wantCheck: "orders_active_assignment_consistency",
			mutate: func(t *testing.T, pool *pgxpool.Pool, f validFixture) {
				var o1, a1 string
				if err := pool.QueryRow(ctx, `
INSERT INTO orders (city_id, restaurant_id, customer_id, idempotency_key, request_hash, status, total, delivery_lat, delivery_lng, payment_due_at, fencing_token, accepted_at, ready_at)
VALUES ($1, $2, $3, 'both-1', 'h', 'READY', 10.00, 12.97, 77.59, now() + interval '15m', 1, now(), now()) RETURNING id`,
					f.cityID, f.restaurantID, f.customerID).Scan(&o1); err != nil {
					t.Fatalf("insert o1: %v", err)
				}
				if err := pool.QueryRow(ctx, `
INSERT INTO assignments (order_id, rider_id, fencing_token, status, lease_expires_at)
VALUES ($1, $2, 1, 'ACTIVE', now() + interval '15m') RETURNING id`, o1, f.riderID).Scan(&a1); err != nil {
					t.Fatalf("insert a1: %v", err)
				}
				if _, err := pool.Exec(ctx, `UPDATE orders SET active_assignment_id = $1 WHERE id = $2`, a1, o1); err != nil {
					t.Fatalf("link a1: %v", err)
				}
				if _, err := pool.Exec(ctx, `
INSERT INTO offers (order_id, rider_id, status, expires_at)
VALUES ($1, $2, 'OFFERED', now() + interval '30s')`, o1, f.riderID); err != nil {
					t.Fatalf("insert offer: %v", err)
				}
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pool := openIsolatedMigratedPool(t)
			f := seedValidFixture(t, pool)
			tc.mutate(t, pool, f)

			rep, err := verifyInvariants(ctx, pool, f.simResult)
			if err == nil {
				t.Fatalf("expected verifyInvariants to fail on %q (%s), but it passed", tc.name, tc.wantCheck)
			}
			found := false
			for _, c := range rep.failedChecks() {
				if c.Name == tc.wantCheck {
					found = true
					break
				}
			}
			if !found {
				t.Fatalf("expected failed check %q, got failed=%+v (err=%v)", tc.wantCheck, rep.failedChecks(), err)
			}
		})
	}
}
