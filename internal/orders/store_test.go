package orders

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	migrations "github.com/jainprakhar845/tomato/db/migrations"
	"github.com/jainprakhar845/tomato/internal/platform/clock"
	"github.com/jainprakhar845/tomato/internal/platform/postgres"
	"github.com/jainprakhar845/tomato/internal/testutil"
	"github.com/jainprakhar845/tomato/internal/types"
)

var storeSchemaSeq atomic.Uint64

func newMigratedPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	base := testutil.DB(t)
	dsn := os.Getenv("TOMATO_TEST_DATABASE_URL")
	schema := fmt.Sprintf("orders_test_%d_%d", os.Getpid(), storeSchemaSeq.Add(1))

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

type seededActors struct {
	cityID       string
	customerID   string
	restaurantID string
}

func seedActors(t *testing.T, pool *pgxpool.Pool, cityName string) seededActors {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var a seededActors
	if err := pool.QueryRow(ctx, `INSERT INTO cities (name) VALUES ($1) RETURNING id`, cityName).Scan(&a.cityID); err != nil {
		t.Fatalf("seed city: %v", err)
	}
	if err := pool.QueryRow(ctx, `INSERT INTO customers (city_id, name) VALUES ($1, $2) RETURNING id`, a.cityID, "cust").Scan(&a.customerID); err != nil {
		t.Fatalf("seed customer: %v", err)
	}
	if err := pool.QueryRow(ctx, `INSERT INTO restaurants (city_id, name, lat, lng) VALUES ($1, $2, $3, $4) RETURNING id`, a.cityID, "rest", 12.97, 77.59).Scan(&a.restaurantID); err != nil {
		t.Fatalf("seed restaurant: %v", err)
	}
	return a
}

func TestService_CreateOrder_PersistsOrderAndItems(t *testing.T) {
	pool := newMigratedPool(t)
	actors := seedActors(t, pool, "Bengaluru")
	now := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	svc := NewService(NewStore(pool)).
		WithPaymentTimeout(20 * time.Minute).
		WithClock(clock.NewFake(now))

	itemID := "sku-1"
	itemName := "Idli"
	res, err := svc.CreateOrder(context.Background(), CreateOrderInput{
		CustomerID:     actors.customerID,
		CustomerCityID: actors.cityID,
		IdempotencyKey: "idem-1",
		RestaurantID:   actors.restaurantID,
		DeliveryLat:    12.98,
		DeliveryLng:    77.60,
		Items: []CreateOrderItem{
			{ItemID: &itemID, Name: &itemName, Qty: 2, Price: 45.5},
			{Qty: 1, Price: 9.0},
		},
	})
	if err != nil {
		t.Fatalf("CreateOrder: %v", err)
	}
	if !res.Created {
		t.Fatalf("Created = false, want true")
	}
	if res.Order.Status != types.StatusPlaced {
		t.Fatalf("Status = %s, want PLACED", res.Order.Status)
	}
	if res.Order.Total != 100.0 {
		t.Fatalf("Total = %v, want 100.0", res.Order.Total)
	}
	if res.Order.IdempotencyKey != "idem-1" {
		t.Fatalf("IdempotencyKey = %q, want idem-1", res.Order.IdempotencyKey)
	}
	wantDue := now.Add(20 * time.Minute)
	if !res.Order.PaymentDueAt.Equal(wantDue) {
		t.Fatalf("PaymentDueAt = %v, want %v", res.Order.PaymentDueAt, wantDue)
	}

	var itemCount int
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM order_items WHERE order_id = $1`, res.Order.ID).Scan(&itemCount); err != nil {
		t.Fatalf("count order_items: %v", err)
	}
	if itemCount != 2 {
		t.Fatalf("order_items count = %d, want 2", itemCount)
	}
}

func TestService_CreateOrder_ItemRoundingMatchesTotal(t *testing.T) {
	pool := newMigratedPool(t)
	actors := seedActors(t, pool, "RoundingCity")
	svc := NewService(NewStore(pool))

	res, err := svc.CreateOrder(context.Background(), CreateOrderInput{
		CustomerID:     actors.customerID,
		CustomerCityID: actors.cityID,
		IdempotencyKey: "round-key",
		RestaurantID:   actors.restaurantID,
		DeliveryLat:    12.97,
		DeliveryLng:    77.59,
		Items: []CreateOrderItem{
			{Qty: 3, Price: 0.336}, // rounded to 0.34 -> 1.02
			{Qty: 3, Price: 0.334}, // rounded to 0.33 -> 0.99
		},
	})
	if err != nil {
		t.Fatalf("CreateOrder: %v", err)
	}
	if res.Order.Total != 2.01 {
		t.Fatalf("Order.Total = %v, want 2.01", res.Order.Total)
	}

	var storedTotal, itemsSum float64
	if err := pool.QueryRow(context.Background(), `SELECT total FROM orders WHERE id = $1`, res.Order.ID).Scan(&storedTotal); err != nil {
		t.Fatalf("query orders.total: %v", err)
	}
	if err := pool.QueryRow(context.Background(), `SELECT COALESCE(SUM(qty * unit_price), 0) FROM order_items WHERE order_id = $1`, res.Order.ID).Scan(&itemsSum); err != nil {
		t.Fatalf("query order_items sum: %v", err)
	}
	if storedTotal != itemsSum {
		t.Fatalf("orders.total = %v, sum(qty * unit_price) = %v; want equal", storedTotal, itemsSum)
	}
}

func TestService_CreateOrder_IdempotencyScopedPerCustomer(t *testing.T) {
	pool := newMigratedPool(t)
	a1 := seedActors(t, pool, "CityA")
	var cust2 string
	if err := pool.QueryRow(context.Background(), `INSERT INTO customers (city_id, name) VALUES ($1, 'cust2') RETURNING id`, a1.cityID).Scan(&cust2); err != nil {
		t.Fatalf("seed customer 2: %v", err)
	}

	svc := NewService(NewStore(pool))
	in1 := CreateOrderInput{
		CustomerID:     a1.customerID,
		CustomerCityID: a1.cityID,
		IdempotencyKey: "shared-key",
		RestaurantID:   a1.restaurantID,
		DeliveryLat:    12.97,
		DeliveryLng:    77.59,
	}
	in2 := in1
	in2.CustomerID = cust2

	r1, err := svc.CreateOrder(context.Background(), in1)
	if err != nil {
		t.Fatalf("customer 1 CreateOrder: %v", err)
	}
	r2, err := svc.CreateOrder(context.Background(), in2)
	if err != nil {
		t.Fatalf("customer 2 CreateOrder: %v", err)
	}
	if !r1.Created || !r2.Created {
		t.Fatalf("both customers should create distinct orders: r1.Created=%v r2.Created=%v", r1.Created, r2.Created)
	}
	if r1.Order.ID == r2.Order.ID {
		t.Fatalf("distinct customers reused order id %s", r1.Order.ID)
	}
}

func TestService_CreateOrder_FailureCases(t *testing.T) {
	pool := newMigratedPool(t)
	cityA := seedActors(t, pool, "CityA")
	cityB := seedActors(t, pool, "CityB")
	svc := NewService(NewStore(pool))

	t.Run("unknown restaurant", func(t *testing.T) {
		_, err := svc.CreateOrder(context.Background(), CreateOrderInput{
			CustomerID:     cityA.customerID,
			CustomerCityID: cityA.cityID,
			IdempotencyKey: "k-rest",
			RestaurantID:   "99999999-9999-4999-8999-999999999999",
			DeliveryLat:    12.97,
			DeliveryLng:    77.59,
		})
		if !errors.Is(err, ErrRestaurantNotFound) {
			t.Fatalf("err = %v, want ErrRestaurantNotFound", err)
		}
	})

	t.Run("unknown customer", func(t *testing.T) {
		_, err := svc.CreateOrder(context.Background(), CreateOrderInput{
			CustomerID:     "88888888-8888-4888-8888-888888888888",
			CustomerCityID: cityA.cityID,
			IdempotencyKey: "k-cust",
			RestaurantID:   cityA.restaurantID,
			DeliveryLat:    12.97,
			DeliveryLng:    77.59,
		})
		if !errors.Is(err, ErrCustomerNotFound) {
			t.Fatalf("err = %v, want ErrCustomerNotFound", err)
		}
	})

	t.Run("cross city order rejected", func(t *testing.T) {
		_, err := svc.CreateOrder(context.Background(), CreateOrderInput{
			CustomerID:     cityA.customerID,
			CustomerCityID: cityA.cityID,
			IdempotencyKey: "k-city",
			RestaurantID:   cityB.restaurantID,
			DeliveryLat:    12.97,
			DeliveryLng:    77.59,
		})
		if !errors.Is(err, ErrCrossCityOrder) {
			t.Fatalf("err = %v, want ErrCrossCityOrder", err)
		}
	})

	var count int
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM orders`).Scan(&count); err != nil {
		t.Fatalf("count orders: %v", err)
	}
	if count != 0 {
		t.Fatalf("orders count = %d, want 0 after failed creates", count)
	}
}

func TestStore_CreateOrder_ConcurrentSameKey(t *testing.T) {
	pool := newMigratedPool(t)
	actors := seedActors(t, pool, "RaceCity")
	svc := NewService(NewStore(pool))

	const workers = 10
	start := make(chan struct{})
	results := make([]CreateOrderResult, workers)
	errs := make([]error, workers)
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			results[idx], errs[idx] = svc.CreateOrder(context.Background(), CreateOrderInput{
				CustomerID:     actors.customerID,
				CustomerCityID: actors.cityID,
				IdempotencyKey: "race-key",
				RestaurantID:   actors.restaurantID,
				DeliveryLat:    12.97,
				DeliveryLng:    77.59,
				Items:          []CreateOrderItem{{Qty: 2, Price: 15}},
			})
		}(i)
	}
	close(start)
	wg.Wait()

	var createdCount int
	var orderID string
	for i := 0; i < workers; i++ {
		if errs[i] != nil {
			t.Fatalf("worker %d error = %v", i, errs[i])
		}
		if results[i].Created {
			createdCount++
		}
		if orderID == "" {
			orderID = results[i].Order.ID
		} else if results[i].Order.ID != orderID {
			t.Fatalf("worker %d got order id %s, want %s", i, results[i].Order.ID, orderID)
		}
	}
	if createdCount != 1 {
		t.Fatalf("createdCount = %d, want 1", createdCount)
	}

	var rows, items int
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM orders`).Scan(&rows); err != nil {
		t.Fatalf("count orders: %v", err)
	}
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM order_items`).Scan(&items); err != nil {
		t.Fatalf("count order_items: %v", err)
	}
	if rows != 1 || items != 1 {
		t.Fatalf("orders=%d items=%d, want 1 and 1", rows, items)
	}
}
