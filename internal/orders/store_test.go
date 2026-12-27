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

func seedRider(t *testing.T, pool *pgxpool.Pool, cityID string) string {
	t.Helper()
	var riderID string
	if err := pool.QueryRow(context.Background(), `INSERT INTO riders (city_id, capacity, is_online) VALUES ($1, 2, true) RETURNING id`, cityID).Scan(&riderID); err != nil {
		t.Fatalf("seed rider: %v", err)
	}
	return riderID
}

func createPlacedOrder(t *testing.T, svc *Service, actors seededActors, key string) types.Order {
	t.Helper()
	res, err := svc.CreateOrder(context.Background(), CreateOrderInput{
		CustomerID:     actors.customerID,
		CustomerCityID: actors.cityID,
		IdempotencyKey: key,
		RestaurantID:   actors.restaurantID,
		DeliveryLat:    12.97,
		DeliveryLng:    77.59,
		Total:          floatPtr(120),
	})
	if err != nil {
		t.Fatalf("CreateOrder(%s): %v", key, err)
	}
	return res.Order
}

func attachAssignment(t *testing.T, pool *pgxpool.Pool, orderID, riderID, status string, linkOrder bool) string {
	t.Helper()
	ctx := context.Background()
	var aid string
	if err := pool.QueryRow(ctx, `
		INSERT INTO assignments (order_id, rider_id, fencing_token, status, lease_expires_at)
		VALUES ($1, $2, 1, $3, now() + interval '5 minutes')
		RETURNING id`, orderID, riderID, status).Scan(&aid); err != nil {
		t.Fatalf("insert assignment (%s): %v", status, err)
	}
	if linkOrder {
		if _, err := pool.Exec(ctx, `UPDATE orders SET active_assignment_id = $1, fencing_token = 1 WHERE id = $2`, aid, orderID); err != nil {
			t.Fatalf("link active_assignment_id: %v", err)
		}
	}
	return aid
}

func TestStore_TransitionStatus_LifecycleAndTimestamps(t *testing.T) {
	pool := newMigratedPool(t)
	actors := seedActors(t, pool, "LifecycleCity")
	store := NewStore(pool)
	svc := NewService(store)

	order := createPlacedOrder(t, svc, actors, "lc-1")
	ctx := context.Background()

	accepted, err := store.TransitionStatus(ctx, TransitionParams{
		OrderID: order.ID,
		From:    types.StatusPlaced,
		To:      types.StatusAccepted,
	})
	if err != nil {
		t.Fatalf("PLACED -> ACCEPTED: %v", err)
	}
	if accepted.Status != types.StatusAccepted || accepted.AcceptedAt == nil {
		t.Fatalf("unexpected accepted order: status=%s accepted_at=%v", accepted.Status, accepted.AcceptedAt)
	}

	ready, err := store.TransitionStatus(ctx, TransitionParams{
		OrderID: order.ID,
		From:    types.StatusAccepted,
		To:      types.StatusReady,
	})
	if err != nil {
		t.Fatalf("ACCEPTED -> READY: %v", err)
	}
	if ready.Status != types.StatusReady || ready.ReadyAt == nil {
		t.Fatalf("unexpected ready order: status=%s ready_at=%v", ready.Status, ready.ReadyAt)
	}

	pickedUp, err := store.TransitionStatus(ctx, TransitionParams{
		OrderID: order.ID,
		From:    types.StatusReady,
		To:      types.StatusPickedUp,
	})
	if err != nil {
		t.Fatalf("READY -> PICKED_UP: %v", err)
	}
	if pickedUp.Status != types.StatusPickedUp || pickedUp.PickedUpAt == nil {
		t.Fatalf("unexpected picked up order: status=%s picked_up_at=%v", pickedUp.Status, pickedUp.PickedUpAt)
	}

	delivered, err := store.TransitionStatus(ctx, TransitionParams{
		OrderID: order.ID,
		From:    types.StatusPickedUp,
		To:      types.StatusDelivered,
	})
	if err != nil {
		t.Fatalf("PICKED_UP -> DELIVERED: %v", err)
	}
	if delivered.Status != types.StatusDelivered || delivered.DeliveredAt == nil {
		t.Fatalf("unexpected delivered order: status=%s delivered_at=%v", delivered.Status, delivered.DeliveredAt)
	}
	if delivered.UpdatedAt.Before(order.UpdatedAt) {
		t.Fatalf("updated_at moved backward: %v < %v", delivered.UpdatedAt, order.UpdatedAt)
	}

	cancelOrder := createPlacedOrder(t, svc, actors, "lc-cancel")
	cancelled, err := store.TransitionStatus(ctx, TransitionParams{
		OrderID:      cancelOrder.ID,
		From:         types.StatusPlaced,
		To:           types.StatusCancelled,
		CancelReason: types.CancelCustomerRequest,
	})
	if err != nil {
		t.Fatalf("PLACED -> CANCELLED: %v", err)
	}
	if cancelled.Status != types.StatusCancelled || cancelled.CancelledAt == nil {
		t.Fatalf("unexpected cancelled order: status=%s cancelled_at=%v", cancelled.Status, cancelled.CancelledAt)
	}
	if cancelled.CancelReason == nil || *cancelled.CancelReason != types.CancelCustomerRequest {
		t.Fatalf("cancel_reason = %v, want %s", cancelled.CancelReason, types.CancelCustomerRequest)
	}
}

func TestStore_TransitionStatus_FailureCases(t *testing.T) {
	pool := newMigratedPool(t)
	actors := seedActors(t, pool, "FailTransCity")
	store := NewStore(pool)
	svc := NewService(store)
	order := createPlacedOrder(t, svc, actors, "ft-1")
	ctx := context.Background()

	t.Run("wrong source status returns ErrIllegalTransition and leaves row unchanged", func(t *testing.T) {
		_, err := store.TransitionStatus(ctx, TransitionParams{
			OrderID: order.ID,
			From:    types.StatusAccepted,
			To:      types.StatusReady,
		})
		if !errors.Is(err, ErrIllegalTransition) {
			t.Fatalf("err = %v, want ErrIllegalTransition", err)
		}
		got, err := store.GetByID(ctx, order.ID)
		if err != nil {
			t.Fatalf("GetByID: %v", err)
		}
		if got.Status != types.StatusPlaced || got.ReadyAt != nil {
			t.Fatalf("order mutated after failed transition: status=%s ready_at=%v", got.Status, got.ReadyAt)
		}
	})

	t.Run("unknown order id returns ErrOrderNotFound", func(t *testing.T) {
		_, err := store.TransitionStatus(ctx, TransitionParams{
			OrderID: "99999999-9999-4999-8999-999999999999",
			From:    types.StatusPlaced,
			To:      types.StatusAccepted,
		})
		if !errors.Is(err, ErrOrderNotFound) {
			t.Fatalf("err = %v, want ErrOrderNotFound", err)
		}
	})

	t.Run("cancelled requires cancel reason", func(t *testing.T) {
		_, err := store.TransitionStatus(ctx, TransitionParams{
			OrderID: order.ID,
			From:    types.StatusPlaced,
			To:      types.StatusCancelled,
		})
		if !errors.Is(err, ErrIllegalTransition) {
			t.Fatalf("err = %v, want ErrIllegalTransition", err)
		}
	})

	t.Run("non-cancelled forbids cancel reason", func(t *testing.T) {
		_, err := store.TransitionStatus(ctx, TransitionParams{
			OrderID:      order.ID,
			From:         types.StatusPlaced,
			To:           types.StatusAccepted,
			CancelReason: types.CancelCustomerRequest,
		})
		if !errors.Is(err, ErrIllegalTransition) {
			t.Fatalf("err = %v, want ErrIllegalTransition", err)
		}
	})

	t.Run("unsupported target status rejected", func(t *testing.T) {
		_, err := store.TransitionStatus(ctx, TransitionParams{
			OrderID: order.ID,
			From:    types.StatusAccepted,
			To:      types.StatusPlaced,
		})
		if !errors.Is(err, ErrIllegalTransition) {
			t.Fatalf("err = %v, want ErrIllegalTransition", err)
		}
	})
}

func TestStore_TransitionStatus_ConcurrentRace(t *testing.T) {
	pool := newMigratedPool(t)
	actors := seedActors(t, pool, "RaceTransCity")
	store := NewStore(pool)
	svc := NewService(store)
	order := createPlacedOrder(t, svc, actors, "rt-1")

	start := make(chan struct{})
	errs := make([]error, 2)
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		<-start
		_, errs[0] = store.TransitionStatus(context.Background(), TransitionParams{
			OrderID: order.ID,
			From:    types.StatusPlaced,
			To:      types.StatusAccepted,
		})
	}()
	go func() {
		defer wg.Done()
		<-start
		_, errs[1] = store.TransitionStatus(context.Background(), TransitionParams{
			OrderID:      order.ID,
			From:         types.StatusPlaced,
			To:           types.StatusCancelled,
			CancelReason: types.CancelCustomerRequest,
		})
	}()
	close(start)
	wg.Wait()

	var okCount, illegalCount int
	for _, err := range errs {
		switch {
		case err == nil:
			okCount++
		case errors.Is(err, ErrIllegalTransition):
			illegalCount++
		default:
			t.Fatalf("unexpected error in concurrent transition race: %v", err)
		}
	}
	if okCount != 1 || illegalCount != 1 {
		t.Fatalf("okCount=%d illegalCount=%d, want 1 and 1 (errs=%v)", okCount, illegalCount, errs)
	}

	got, err := store.GetByID(context.Background(), order.ID)
	if err != nil {
		t.Fatalf("GetByID: %v", err)
	}
	if errs[0] == nil && (got.Status != types.StatusAccepted || got.AcceptedAt == nil || got.CancelledAt != nil) {
		t.Fatalf("accepted won but persisted order is %+v", got)
	}
	if errs[1] == nil && (got.Status != types.StatusCancelled || got.CancelledAt == nil || got.AcceptedAt != nil) {
		t.Fatalf("cancelled won but persisted order is %+v", got)
	}
}

func TestStore_GetByID_AssignedRiderVisibility(t *testing.T) {
	pool := newMigratedPool(t)
	actors := seedActors(t, pool, "RiderVisCity")
	riderID := seedRider(t, pool, actors.cityID)
	store := NewStore(pool)
	svc := NewService(store)
	ctx := context.Background()

	t.Run("unassigned order has nil AssignedRiderID", func(t *testing.T) {
		order := createPlacedOrder(t, svc, actors, "vis-none")
		got, err := store.GetByID(ctx, order.ID)
		if err != nil {
			t.Fatalf("GetByID: %v", err)
		}
		if got.AssignedRiderID != nil {
			t.Fatalf("AssignedRiderID = %v, want nil", *got.AssignedRiderID)
		}
	})

	t.Run("active assignment populates AssignedRiderID", func(t *testing.T) {
		order := createPlacedOrder(t, svc, actors, "vis-active")
		attachAssignment(t, pool, order.ID, riderID, "ACTIVE", true)
		got, err := store.GetByID(ctx, order.ID)
		if err != nil {
			t.Fatalf("GetByID: %v", err)
		}
		if got.AssignedRiderID == nil || *got.AssignedRiderID != riderID {
			t.Fatalf("AssignedRiderID = %v, want %s", got.AssignedRiderID, riderID)
		}
	})

	t.Run("revoked assignment leaves AssignedRiderID nil even if still linked", func(t *testing.T) {
		order := createPlacedOrder(t, svc, actors, "vis-revoked")
		attachAssignment(t, pool, order.ID, riderID, "REVOKED", true)
		got, err := store.GetByID(ctx, order.ID)
		if err != nil {
			t.Fatalf("GetByID: %v", err)
		}
		if got.AssignedRiderID != nil {
			t.Fatalf("AssignedRiderID = %v, want nil for REVOKED assignment", *got.AssignedRiderID)
		}
	})

	t.Run("completed assignment leaves AssignedRiderID nil (T14 decision)", func(t *testing.T) {
		order := createPlacedOrder(t, svc, actors, "vis-completed")
		attachAssignment(t, pool, order.ID, riderID, "COMPLETED", true)
		got, err := store.GetByID(ctx, order.ID)
		if err != nil {
			t.Fatalf("GetByID: %v", err)
		}
		if got.AssignedRiderID != nil {
			t.Fatalf("AssignedRiderID = %v, want nil for COMPLETED assignment", *got.AssignedRiderID)
		}
	})
}

func TestStore_MarkReady_SuccessAndDispatchState(t *testing.T) {
	pool := newMigratedPool(t)
	actors := seedActors(t, pool, "MarkReadyCity")
	store := NewStore(pool)
	svc := NewService(store)
	ctx := context.Background()

	order := createPlacedOrder(t, svc, actors, "mr-1")
	accepted, err := store.TransitionStatus(ctx, TransitionParams{
		OrderID: order.ID,
		From:    types.StatusPlaced,
		To:      types.StatusAccepted,
	})
	if err != nil {
		t.Fatalf("accept order: %v", err)
	}

	ready, err := store.MarkReady(ctx, order.ID, actors.restaurantID)
	if err != nil {
		t.Fatalf("MarkReady: %v", err)
	}
	if ready.Status != types.StatusReady || ready.ReadyAt == nil {
		t.Fatalf("unexpected ready order: status=%s ready_at=%v", ready.Status, ready.ReadyAt)
	}
	if ready.UpdatedAt.Before(accepted.UpdatedAt) {
		t.Fatalf("updated_at moved backward: %v < %v", ready.UpdatedAt, accepted.UpdatedAt)
	}

	var (
		attempt        int
		lastEnqueuedAt *time.Time
		nextAttemptAt  time.Time
	)
	if err := pool.QueryRow(ctx, `
		SELECT attempt, last_enqueued_at, next_attempt_at
		FROM dispatch_state WHERE order_id = $1`, order.ID).Scan(&attempt, &lastEnqueuedAt, &nextAttemptAt); err != nil {
		t.Fatalf("query dispatch_state: %v", err)
	}
	if attempt != 0 || lastEnqueuedAt != nil || nextAttemptAt.IsZero() {
		t.Fatalf("unexpected dispatch_state: attempt=%d last_enqueued_at=%v next_attempt_at=%v", attempt, lastEnqueuedAt, nextAttemptAt)
	}

	// Upsert path: pre-existing dispatch_state row is reset to attempt=0 and fresh next_attempt_at.
	order2 := createPlacedOrder(t, svc, actors, "mr-upsert")
	if _, err := store.TransitionStatus(ctx, TransitionParams{
		OrderID: order2.ID,
		From:    types.StatusPlaced,
		To:      types.StatusAccepted,
	}); err != nil {
		t.Fatalf("accept order2: %v", err)
	}
	oldTime := time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)
	if _, err := pool.Exec(ctx, `
		INSERT INTO dispatch_state (order_id, attempt, last_enqueued_at, next_attempt_at)
		VALUES ($1, 5, $2, $2)`, order2.ID, oldTime); err != nil {
		t.Fatalf("seed stale dispatch_state: %v", err)
	}
	if _, err := store.MarkReady(ctx, order2.ID, actors.restaurantID); err != nil {
		t.Fatalf("MarkReady upsert: %v", err)
	}
	var updatedAttempt int
	var updatedNext time.Time
	if err := pool.QueryRow(ctx, `
		SELECT attempt, next_attempt_at FROM dispatch_state WHERE order_id = $1`, order2.ID).Scan(&updatedAttempt, &updatedNext); err != nil {
		t.Fatalf("query upserted dispatch_state: %v", err)
	}
	if updatedAttempt != 0 || !updatedNext.After(oldTime) {
		t.Fatalf("dispatch_state not reset on conflict: attempt=%d next_attempt_at=%v", updatedAttempt, updatedNext)
	}
}

func TestStore_MarkReady_FailureCases(t *testing.T) {
	pool := newMigratedPool(t)
	actors := seedActors(t, pool, "MarkReadyFailCity")
	store := NewStore(pool)
	svc := NewService(store)
	ctx := context.Background()

	var otherRestID string
	if err := pool.QueryRow(ctx, `INSERT INTO restaurants (city_id, name, lat, lng) VALUES ($1, 'other-rest', 12.98, 77.60) RETURNING id`, actors.cityID).Scan(&otherRestID); err != nil {
		t.Fatalf("seed other restaurant: %v", err)
	}

	assertNoDispatchState := func(t *testing.T, orderID string) {
		t.Helper()
		var n int
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM dispatch_state WHERE order_id = $1`, orderID).Scan(&n); err != nil {
			t.Fatalf("count dispatch_state: %v", err)
		}
		if n != 0 {
			t.Fatalf("dispatch_state count for %s = %d, want 0", orderID, n)
		}
	}

	t.Run("unknown order returns ErrOrderNotFound", func(t *testing.T) {
		_, err := store.MarkReady(ctx, "99999999-9999-4999-8999-999999999999", actors.restaurantID)
		if !errors.Is(err, ErrOrderNotFound) {
			t.Fatalf("err = %v, want ErrOrderNotFound", err)
		}
	})

	t.Run("other restaurant forbidden on ACCEPTED order", func(t *testing.T) {
		order := createPlacedOrder(t, svc, actors, "mr-other-acc")
		if _, err := store.TransitionStatus(ctx, TransitionParams{OrderID: order.ID, From: types.StatusPlaced, To: types.StatusAccepted}); err != nil {
			t.Fatalf("accept: %v", err)
		}
		_, err := store.MarkReady(ctx, order.ID, otherRestID)
		if !errors.Is(err, ErrForbidden) {
			t.Fatalf("err = %v, want ErrForbidden", err)
		}
		got, err := store.GetByID(ctx, order.ID)
		if err != nil {
			t.Fatalf("GetByID: %v", err)
		}
		if got.Status != types.StatusAccepted {
			t.Fatalf("status = %s, want ACCEPTED", got.Status)
		}
		assertNoDispatchState(t, order.ID)
	})

	t.Run("other restaurant forbidden on PLACED order without leaking state", func(t *testing.T) {
		order := createPlacedOrder(t, svc, actors, "mr-other-placed")
		_, err := store.MarkReady(ctx, order.ID, otherRestID)
		if !errors.Is(err, ErrForbidden) {
			t.Fatalf("err = %v, want ErrForbidden", err)
		}
		assertNoDispatchState(t, order.ID)
	})

	t.Run("dispatch_state failure rolls back READY transition", func(t *testing.T) {
		order := createPlacedOrder(t, svc, actors, "mr-dispatch-failure")
		if _, err := store.TransitionStatus(ctx, TransitionParams{
			OrderID: order.ID,
			From:    types.StatusPlaced,
			To:      types.StatusAccepted,
		}); err != nil {
			t.Fatalf("accept order: %v", err)
		}
		if _, err := pool.Exec(ctx, `
			ALTER TABLE dispatch_state
			ADD CONSTRAINT dispatch_state_reject_attempt CHECK (attempt < 0)`); err != nil {
			t.Fatalf("add dispatch_state failure constraint: %v", err)
		}

		if _, err := store.MarkReady(ctx, order.ID, actors.restaurantID); err == nil {
			t.Fatal("MarkReady error = nil, want dispatch_state write failure")
		}
		got, err := store.GetByID(ctx, order.ID)
		if err != nil {
			t.Fatalf("GetByID after failed MarkReady: %v", err)
		}
		if got.Status != types.StatusAccepted || got.ReadyAt != nil {
			t.Fatalf("order after failed MarkReady = (status=%s, ready_at=%v), want (ACCEPTED, nil)", got.Status, got.ReadyAt)
		}
		assertNoDispatchState(t, order.ID)
	})

	for _, status := range []types.OrderStatus{
		types.StatusPlaced,
		types.StatusReady,
		types.StatusPickedUp,
		types.StatusDelivered,
		types.StatusCancelled,
	} {
		t.Run("illegal source status/"+string(status), func(t *testing.T) {
			order := createPlacedOrder(t, svc, actors, "mr-bad-"+string(status))
			if status != types.StatusPlaced {
				if _, err := pool.Exec(ctx, `UPDATE orders SET status = $1 WHERE id = $2`, string(status), order.ID); err != nil {
					t.Fatalf("set status %s: %v", status, err)
				}
			}
			_, err := store.MarkReady(ctx, order.ID, actors.restaurantID)
			if !errors.Is(err, ErrIllegalTransition) {
				t.Fatalf("err = %v, want ErrIllegalTransition", err)
			}
			got, err := store.GetByID(ctx, order.ID)
			if err != nil {
				t.Fatalf("GetByID: %v", err)
			}
			if got.Status != status {
				t.Fatalf("status mutated to %s, want %s", got.Status, status)
			}
			assertNoDispatchState(t, order.ID)
		})
	}
}

func TestStore_MarkReady_ConcurrentRace(t *testing.T) {
	pool := newMigratedPool(t)
	actors := seedActors(t, pool, "MarkReadyRaceCity")
	store := NewStore(pool)
	svc := NewService(store)
	ctx := context.Background()

	order := createPlacedOrder(t, svc, actors, "mr-race")
	if _, err := store.TransitionStatus(ctx, TransitionParams{
		OrderID: order.ID,
		From:    types.StatusPlaced,
		To:      types.StatusAccepted,
	}); err != nil {
		t.Fatalf("accept order: %v", err)
	}

	start := make(chan struct{})
	errs := make([]error, 2)
	var wg sync.WaitGroup
	wg.Add(2)
	for i := 0; i < 2; i++ {
		go func(idx int) {
			defer wg.Done()
			<-start
			_, errs[idx] = store.MarkReady(ctx, order.ID, actors.restaurantID)
		}(i)
	}
	close(start)
	wg.Wait()

	var okCount, illegalCount int
	for _, err := range errs {
		switch {
		case err == nil:
			okCount++
		case errors.Is(err, ErrIllegalTransition):
			illegalCount++
		default:
			t.Fatalf("unexpected error in concurrent MarkReady race: %v", err)
		}
	}
	if okCount != 1 || illegalCount != 1 {
		t.Fatalf("okCount=%d illegalCount=%d, want 1 and 1 (errs=%v)", okCount, illegalCount, errs)
	}

	var dsCount int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM dispatch_state WHERE order_id = $1`, order.ID).Scan(&dsCount); err != nil {
		t.Fatalf("count dispatch_state: %v", err)
	}
	if dsCount != 1 {
		t.Fatalf("dispatch_state count = %d, want 1", dsCount)
	}
}

func makeReadyAssignedOrder(t *testing.T, pool *pgxpool.Pool, svc *Service, actors seededActors, riderID, key string) (types.Order, string) {
	t.Helper()
	ctx := context.Background()
	order := createPlacedOrder(t, svc, actors, key)
	if _, err := pool.Exec(ctx, `UPDATE orders SET status = 'READY', accepted_at = now(), ready_at = now() WHERE id = $1`, order.ID); err != nil {
		t.Fatalf("set READY: %v", err)
	}
	aid := attachAssignment(t, pool, order.ID, riderID, "ACTIVE", true)
	return order, aid
}

func TestStore_RiderTransition_PickupAndDeliverLifecycle(t *testing.T) {
	pool := newMigratedPool(t)
	actors := seedActors(t, pool, "RiderLifecycleCity")
	riderID := seedRider(t, pool, actors.cityID)
	store := NewStore(pool)
	svc := NewService(store)
	ctx := context.Background()

	order, aid := makeReadyAssignedOrder(t, pool, svc, actors, riderID, "rt-life-1")

	pickedUp, err := store.RiderTransition(ctx, RiderTransitionParams{
		OrderID:     order.ID,
		From:        types.StatusReady,
		To:          types.StatusPickedUp,
		RiderID:     riderID,
		RiderCityID: actors.cityID,
	})
	if err != nil {
		t.Fatalf("PICKED_UP: %v", err)
	}
	if pickedUp.Status != types.StatusPickedUp || pickedUp.PickedUpAt == nil || pickedUp.DeliveredAt != nil {
		t.Fatalf("unexpected pickedUp order: status=%s picked_up_at=%v delivered_at=%v", pickedUp.Status, pickedUp.PickedUpAt, pickedUp.DeliveredAt)
	}
	if pickedUp.AssignedRiderID == nil || *pickedUp.AssignedRiderID != riderID {
		t.Fatalf("pickedUp.AssignedRiderID = %v, want %s", pickedUp.AssignedRiderID, riderID)
	}
	if pickedUp.FencingToken != 1 {
		t.Fatalf("pickedUp.FencingToken = %d, want 1 (unchanged)", pickedUp.FencingToken)
	}

	var assignStatus string
	var assignEnded *time.Time
	if err := pool.QueryRow(ctx, `SELECT status, ended_at FROM assignments WHERE id = $1`, aid).Scan(&assignStatus, &assignEnded); err != nil {
		t.Fatalf("query assignment after PICKED_UP: %v", err)
	}
	if assignStatus != "ACTIVE" || assignEnded != nil {
		t.Fatalf("assignment after PICKED_UP = (%s, %v), want (ACTIVE, nil)", assignStatus, assignEnded)
	}

	delivered, err := store.RiderTransition(ctx, RiderTransitionParams{
		OrderID:     order.ID,
		From:        types.StatusPickedUp,
		To:          types.StatusDelivered,
		RiderID:     riderID,
		RiderCityID: actors.cityID,
	})
	if err != nil {
		t.Fatalf("DELIVERED: %v", err)
	}
	if delivered.Status != types.StatusDelivered || delivered.DeliveredAt == nil || delivered.PickedUpAt == nil {
		t.Fatalf("unexpected delivered order: status=%s picked_up_at=%v delivered_at=%v", delivered.Status, delivered.PickedUpAt, delivered.DeliveredAt)
	}
	if !delivered.PickedUpAt.Equal(*pickedUp.PickedUpAt) {
		t.Fatalf("picked_up_at changed on DELIVERED: %v -> %v", *pickedUp.PickedUpAt, *delivered.PickedUpAt)
	}
	if delivered.UpdatedAt.Before(pickedUp.UpdatedAt) {
		t.Fatalf("updated_at moved backward: %v < %v", delivered.UpdatedAt, pickedUp.UpdatedAt)
	}
	if delivered.AssignedRiderID != nil {
		t.Fatalf("delivered.AssignedRiderID = %v, want nil (T14 decision)", *delivered.AssignedRiderID)
	}
	if delivered.ActiveAssignmentID == nil || *delivered.ActiveAssignmentID != aid {
		t.Fatalf("delivered.ActiveAssignmentID = %v, want %s (kept per §4.4)", delivered.ActiveAssignmentID, aid)
	}
	if err := pool.QueryRow(ctx, `SELECT status, ended_at FROM assignments WHERE id = $1`, aid).Scan(&assignStatus, &assignEnded); err != nil {
		t.Fatalf("query assignment after DELIVERED: %v", err)
	}
	if assignStatus != "COMPLETED" || assignEnded == nil {
		t.Fatalf("assignment after DELIVERED = (%s, %v), want (COMPLETED, non-nil)", assignStatus, assignEnded)
	}

	// Duplicate DELIVERED / PICKED_UP from the delivering rider reports ErrIllegalTransition,
	// while another rider still gets ErrRiderNotAssigned without learning status.
	otherRider := seedRider(t, pool, actors.cityID)
	if _, err := store.RiderTransition(ctx, RiderTransitionParams{
		OrderID:     order.ID,
		From:        types.StatusReady,
		To:          types.StatusPickedUp,
		RiderID:     riderID,
		RiderCityID: actors.cityID,
	}); !errors.Is(err, ErrIllegalTransition) {
		t.Fatalf("delivering rider PICKED_UP post-DELIVERED err = %v, want ErrIllegalTransition", err)
	}
	if _, err := store.RiderTransition(ctx, RiderTransitionParams{
		OrderID:     order.ID,
		From:        types.StatusPickedUp,
		To:          types.StatusDelivered,
		RiderID:     otherRider,
		RiderCityID: actors.cityID,
	}); !errors.Is(err, ErrRiderNotAssigned) {
		t.Fatalf("other rider DELIVERED post-DELIVERED err = %v, want ErrRiderNotAssigned", err)
	}

	// Verify GetOrder post-DELIVERED read policy: rider forbidden, others allowed.
	if _, err := svc.GetOrder(ctx, order.ID, ActorRider, riderID); !errors.Is(err, ErrForbidden) {
		t.Fatalf("rider GetOrder post-DELIVERED err = %v, want ErrForbidden", err)
	}
	for _, tc := range []struct {
		actor ActorKind
		id    string
	}{
		{ActorCustomer, actors.customerID},
		{ActorRestaurant, actors.restaurantID},
		{ActorAdmin, "admin-id"},
	} {
		got, err := svc.GetOrder(ctx, order.ID, tc.actor, tc.id)
		if err != nil {
			t.Fatalf("%s GetOrder post-DELIVERED: %v", tc.actor, err)
		}
		if got.Status != types.StatusDelivered || got.AssignedRiderID != nil {
			t.Fatalf("%s GetOrder post-DELIVERED = (%s, %v), want (DELIVERED, nil)", tc.actor, got.Status, got.AssignedRiderID)
		}
	}
}

func TestStore_RiderTransition_FailureCases(t *testing.T) {
	pool := newMigratedPool(t)
	cityA := seedActors(t, pool, "RiderFailCityA")
	cityB := seedActors(t, pool, "RiderFailCityB")
	rider1 := seedRider(t, pool, cityA.cityID)
	rider2 := seedRider(t, pool, cityA.cityID)
	store := NewStore(pool)
	svc := NewService(store)
	ctx := context.Background()

	t.Run("unsupported transition pairs rejected", func(t *testing.T) {
		for _, tc := range []struct{ from, to types.OrderStatus }{
			{types.StatusPlaced, types.StatusAccepted},
			{types.StatusAccepted, types.StatusReady},
			{types.StatusPlaced, types.StatusPickedUp},
			{types.StatusReady, types.StatusDelivered},
			{types.StatusPickedUp, types.StatusCancelled},
		} {
			_, err := store.RiderTransition(ctx, RiderTransitionParams{
				OrderID:     "99999999-9999-4999-8999-999999999999",
				From:        tc.from,
				To:          tc.to,
				RiderID:     rider1,
				RiderCityID: cityA.cityID,
			})
			if !errors.Is(err, ErrIllegalTransition) {
				t.Fatalf("(%s -> %s) err = %v, want ErrIllegalTransition", tc.from, tc.to, err)
			}
		}
	})

	t.Run("unknown rider returns ErrRiderNotFound", func(t *testing.T) {
		order, _ := makeReadyAssignedOrder(t, pool, svc, cityA, rider1, "rf-unknown-rider")
		_, err := store.RiderTransition(ctx, RiderTransitionParams{
			OrderID:     order.ID,
			From:        types.StatusReady,
			To:          types.StatusPickedUp,
			RiderID:     "88888888-8888-4888-8888-888888888888",
			RiderCityID: cityA.cityID,
		})
		if !errors.Is(err, ErrRiderNotFound) {
			t.Fatalf("err = %v, want ErrRiderNotFound", err)
		}
	})

	t.Run("mismatched rider city claim returns ErrRiderNotFound", func(t *testing.T) {
		order, _ := makeReadyAssignedOrder(t, pool, svc, cityA, rider1, "rf-wrong-city-claim")
		_, err := store.RiderTransition(ctx, RiderTransitionParams{
			OrderID:     order.ID,
			From:        types.StatusReady,
			To:          types.StatusPickedUp,
			RiderID:     rider1,
			RiderCityID: cityB.cityID,
		})
		if !errors.Is(err, ErrRiderNotFound) {
			t.Fatalf("err = %v, want ErrRiderNotFound", err)
		}
	})

	t.Run("unknown order returns ErrOrderNotFound", func(t *testing.T) {
		_, err := store.RiderTransition(ctx, RiderTransitionParams{
			OrderID:     "99999999-9999-4999-8999-999999999999",
			From:        types.StatusReady,
			To:          types.StatusPickedUp,
			RiderID:     rider1,
			RiderCityID: cityA.cityID,
		})
		if !errors.Is(err, ErrOrderNotFound) {
			t.Fatalf("err = %v, want ErrOrderNotFound", err)
		}
	})

	t.Run("cross-city order returns ErrRiderNotAssigned", func(t *testing.T) {
		orderB, _ := makeReadyAssignedOrder(t, pool, svc, cityB, rider1, "rf-cross-city-order")
		_, err := store.RiderTransition(ctx, RiderTransitionParams{
			OrderID:     orderB.ID,
			From:        types.StatusReady,
			To:          types.StatusPickedUp,
			RiderID:     rider1,
			RiderCityID: cityA.cityID,
		})
		if !errors.Is(err, ErrRiderNotAssigned) {
			t.Fatalf("err = %v, want ErrRiderNotAssigned", err)
		}
	})

	t.Run("order without active assignment returns ErrRiderNotAssigned", func(t *testing.T) {
		order := createPlacedOrder(t, svc, cityA, "rf-no-assign")
		if _, err := pool.Exec(ctx, `UPDATE orders SET status = 'READY' WHERE id = $1`, order.ID); err != nil {
			t.Fatalf("set READY: %v", err)
		}
		for _, tc := range []struct{ from, to types.OrderStatus }{
			{types.StatusReady, types.StatusPickedUp},
			{types.StatusPickedUp, types.StatusDelivered},
		} {
			_, err := store.RiderTransition(ctx, RiderTransitionParams{
				OrderID:     order.ID,
				From:        tc.from,
				To:          tc.to,
				RiderID:     rider1,
				RiderCityID: cityA.cityID,
			})
			if !errors.Is(err, ErrRiderNotAssigned) {
				t.Fatalf("(%s -> %s) err = %v, want ErrRiderNotAssigned", tc.from, tc.to, err)
			}
		}
	})

	t.Run("unassigned rider on PLACED order gets ErrRiderNotAssigned without leaking status", func(t *testing.T) {
		order := createPlacedOrder(t, svc, cityA, "rf-no-leak")
		_, err := store.RiderTransition(ctx, RiderTransitionParams{
			OrderID:     order.ID,
			From:        types.StatusReady,
			To:          types.StatusPickedUp,
			RiderID:     rider1,
			RiderCityID: cityA.cityID,
		})
		if !errors.Is(err, ErrRiderNotAssigned) {
			t.Fatalf("err = %v, want ErrRiderNotAssigned", err)
		}
	})

	t.Run("assignment owned by another rider returns ErrRiderNotAssigned", func(t *testing.T) {
		order, _ := makeReadyAssignedOrder(t, pool, svc, cityA, rider1, "rf-other-rider")
		_, err := store.RiderTransition(ctx, RiderTransitionParams{
			OrderID:     order.ID,
			From:        types.StatusReady,
			To:          types.StatusPickedUp,
			RiderID:     rider2,
			RiderCityID: cityA.cityID,
		})
		if !errors.Is(err, ErrRiderNotAssigned) {
			t.Fatalf("err = %v, want ErrRiderNotAssigned", err)
		}
		got, err := store.GetByID(ctx, order.ID)
		if err != nil {
			t.Fatalf("GetByID: %v", err)
		}
		if got.Status != types.StatusReady || got.PickedUpAt != nil {
			t.Fatalf("order mutated: status=%s picked_up_at=%v", got.Status, got.PickedUpAt)
		}
	})

	t.Run("revoked and completed assignments fail fence", func(t *testing.T) {
		for _, st := range []string{"REVOKED", "COMPLETED"} {
			order := createPlacedOrder(t, svc, cityA, "rf-assign-"+st)
			if _, err := pool.Exec(ctx, `UPDATE orders SET status = 'READY' WHERE id = $1`, order.ID); err != nil {
				t.Fatalf("set READY: %v", err)
			}
			attachAssignment(t, pool, order.ID, rider1, st, true)
			_, err := store.RiderTransition(ctx, RiderTransitionParams{
				OrderID:     order.ID,
				From:        types.StatusReady,
				To:          types.StatusPickedUp,
				RiderID:     rider1,
				RiderCityID: cityA.cityID,
			})
			if !errors.Is(err, ErrRiderNotAssigned) {
				t.Fatalf("status=%s err = %v, want ErrRiderNotAssigned", st, err)
			}
		}
	})

	t.Run("reassigned rider 1 fails fence while rider 2 succeeds", func(t *testing.T) {
		order, aid1 := makeReadyAssignedOrder(t, pool, svc, cityA, rider1, "rf-reassigned")
		if _, err := pool.Exec(ctx, `UPDATE assignments SET status = 'REVOKED', ended_at = now() WHERE id = $1`, aid1); err != nil {
			t.Fatalf("revoke aid1: %v", err)
		}
		attachAssignment(t, pool, order.ID, rider2, "ACTIVE", true)

		_, err := store.RiderTransition(ctx, RiderTransitionParams{
			OrderID:     order.ID,
			From:        types.StatusReady,
			To:          types.StatusPickedUp,
			RiderID:     rider1,
			RiderCityID: cityA.cityID,
		})
		if !errors.Is(err, ErrRiderNotAssigned) {
			t.Fatalf("stale rider1 err = %v, want ErrRiderNotAssigned", err)
		}
		got, err := store.RiderTransition(ctx, RiderTransitionParams{
			OrderID:     order.ID,
			From:        types.StatusReady,
			To:          types.StatusPickedUp,
			RiderID:     rider2,
			RiderCityID: cityA.cityID,
		})
		if err != nil {
			t.Fatalf("rider2 PICKED_UP: %v", err)
		}
		if got.Status != types.StatusPickedUp {
			t.Fatalf("status = %s, want PICKED_UP", got.Status)
		}
	})

	for _, status := range []types.OrderStatus{
		types.StatusPlaced,
		types.StatusAccepted,
		types.StatusPickedUp,
		types.StatusDelivered,
		types.StatusCancelled,
	} {
		t.Run("illegal source status for PICKED_UP/"+string(status), func(t *testing.T) {
			order, _ := makeReadyAssignedOrder(t, pool, svc, cityA, rider1, "rf-pu-"+string(status))
			if _, err := pool.Exec(ctx, `UPDATE orders SET status = $1 WHERE id = $2`, string(status), order.ID); err != nil {
				t.Fatalf("set status %s: %v", status, err)
			}
			_, err := store.RiderTransition(ctx, RiderTransitionParams{
				OrderID:     order.ID,
				From:        types.StatusReady,
				To:          types.StatusPickedUp,
				RiderID:     rider1,
				RiderCityID: cityA.cityID,
			})
			if !errors.Is(err, ErrIllegalTransition) {
				t.Fatalf("err = %v, want ErrIllegalTransition", err)
			}
			got, err := store.GetByID(ctx, order.ID)
			if err != nil {
				t.Fatalf("GetByID: %v", err)
			}
			if got.Status != status || got.PickedUpAt != nil {
				t.Fatalf("order mutated: status=%s picked_up_at=%v", got.Status, got.PickedUpAt)
			}
		})
	}

	for _, status := range []types.OrderStatus{
		types.StatusPlaced,
		types.StatusAccepted,
		types.StatusReady,
		types.StatusDelivered,
		types.StatusCancelled,
	} {
		t.Run("illegal source status for DELIVERED/"+string(status), func(t *testing.T) {
			order, aid := makeReadyAssignedOrder(t, pool, svc, cityA, rider1, "rf-del-"+string(status))
			if _, err := pool.Exec(ctx, `UPDATE orders SET status = $1 WHERE id = $2`, string(status), order.ID); err != nil {
				t.Fatalf("set status %s: %v", status, err)
			}
			_, err := store.RiderTransition(ctx, RiderTransitionParams{
				OrderID:     order.ID,
				From:        types.StatusPickedUp,
				To:          types.StatusDelivered,
				RiderID:     rider1,
				RiderCityID: cityA.cityID,
			})
			if !errors.Is(err, ErrIllegalTransition) {
				t.Fatalf("err = %v, want ErrIllegalTransition", err)
			}
			got, err := store.GetByID(ctx, order.ID)
			if err != nil {
				t.Fatalf("GetByID: %v", err)
			}
			if got.Status != status || got.DeliveredAt != nil {
				t.Fatalf("order mutated: status=%s delivered_at=%v", got.Status, got.DeliveredAt)
			}
			var assignStatus string
			if err := pool.QueryRow(ctx, `SELECT status FROM assignments WHERE id = $1`, aid).Scan(&assignStatus); err != nil {
				t.Fatalf("query assignment: %v", err)
			}
			if assignStatus != "ACTIVE" {
				t.Fatalf("assignment status mutated to %s, want ACTIVE", assignStatus)
			}
		})
	}

	t.Run("assignment completion failure rolls back DELIVERED transition", func(t *testing.T) {
		rbPool := newMigratedPool(t)
		rbActors := seedActors(t, rbPool, "RiderRollbackCity")
		rbRider := seedRider(t, rbPool, rbActors.cityID)
		rbStore := NewStore(rbPool)
		rbSvc := NewService(rbStore)

		order, aid := makeReadyAssignedOrder(t, rbPool, rbSvc, rbActors, rbRider, "rf-del-rollback")
		if _, err := rbPool.Exec(ctx, `UPDATE orders SET status = 'PICKED_UP', picked_up_at = now() WHERE id = $1`, order.ID); err != nil {
			t.Fatalf("set PICKED_UP: %v", err)
		}
		if _, err := rbPool.Exec(ctx, `
			ALTER TABLE assignments
			ADD CONSTRAINT assignments_reject_completed CHECK (status <> 'COMPLETED')`); err != nil {
			t.Fatalf("add assignments failure constraint: %v", err)
		}

		if _, err := rbStore.RiderTransition(ctx, RiderTransitionParams{
			OrderID:     order.ID,
			From:        types.StatusPickedUp,
			To:          types.StatusDelivered,
			RiderID:     rbRider,
			RiderCityID: rbActors.cityID,
		}); err == nil {
			t.Fatal("RiderTransition DELIVERED error = nil, want assignment update failure")
		}
		got, err := rbStore.GetByID(ctx, order.ID)
		if err != nil {
			t.Fatalf("GetByID after rollback: %v", err)
		}
		if got.Status != types.StatusPickedUp || got.DeliveredAt != nil {
			t.Fatalf("order after rollback = (status=%s, delivered_at=%v), want (PICKED_UP, nil)", got.Status, got.DeliveredAt)
		}
		var assignStatus string
		var endedAt *time.Time
		if err := rbPool.QueryRow(ctx, `SELECT status, ended_at FROM assignments WHERE id = $1`, aid).Scan(&assignStatus, &endedAt); err != nil {
			t.Fatalf("query assignment after rollback: %v", err)
		}
		if assignStatus != "ACTIVE" || endedAt != nil {
			t.Fatalf("assignment after rollback = (%s, %v), want (ACTIVE, nil)", assignStatus, endedAt)
		}
	})
}

func TestStore_RiderTransition_ConcurrentRaces(t *testing.T) {
	pool := newMigratedPool(t)
	actors := seedActors(t, pool, "RiderRaceCity")
	rider1 := seedRider(t, pool, actors.cityID)
	rider2 := seedRider(t, pool, actors.cityID)
	store := NewStore(pool)
	svc := NewService(store)
	ctx := context.Background()

	t.Run("duplicate parallel PICKED_UP allows exactly one", func(t *testing.T) {
		order, _ := makeReadyAssignedOrder(t, pool, svc, actors, rider1, "rr-dup-pu")
		const n = 6
		start := make(chan struct{})
		errs := make([]error, n)
		var wg sync.WaitGroup
		for i := 0; i < n; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				<-start
				_, errs[idx] = store.RiderTransition(ctx, RiderTransitionParams{
					OrderID:     order.ID,
					From:        types.StatusReady,
					To:          types.StatusPickedUp,
					RiderID:     rider1,
					RiderCityID: actors.cityID,
				})
			}(i)
		}
		close(start)
		wg.Wait()

		var okCount, illegalCount int
		for _, err := range errs {
			switch {
			case err == nil:
				okCount++
			case errors.Is(err, ErrIllegalTransition):
				illegalCount++
			default:
				t.Fatalf("unexpected error: %v", err)
			}
		}
		if okCount != 1 || illegalCount != n-1 {
			t.Fatalf("okCount=%d illegalCount=%d, want 1 and %d", okCount, illegalCount, n-1)
		}
	})

	t.Run("assigned vs unassigned parallel PICKED_UP", func(t *testing.T) {
		order, _ := makeReadyAssignedOrder(t, pool, svc, actors, rider1, "rr-vs-unassigned")
		start := make(chan struct{})
		errs := make([]error, 2)
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			_, errs[0] = store.RiderTransition(ctx, RiderTransitionParams{
				OrderID:     order.ID,
				From:        types.StatusReady,
				To:          types.StatusPickedUp,
				RiderID:     rider1,
				RiderCityID: actors.cityID,
			})
		}()
		go func() {
			defer wg.Done()
			<-start
			_, errs[1] = store.RiderTransition(ctx, RiderTransitionParams{
				OrderID:     order.ID,
				From:        types.StatusReady,
				To:          types.StatusPickedUp,
				RiderID:     rider2,
				RiderCityID: actors.cityID,
			})
		}()
		close(start)
		wg.Wait()

		if errs[0] != nil {
			t.Fatalf("assigned rider1 error = %v, want nil", errs[0])
		}
		if !errors.Is(errs[1], ErrRiderNotAssigned) {
			t.Fatalf("unassigned rider2 error = %v, want ErrRiderNotAssigned", errs[1])
		}
	})

	t.Run("duplicate parallel DELIVERED allows exactly one and completes assignment", func(t *testing.T) {
		order, aid := makeReadyAssignedOrder(t, pool, svc, actors, rider1, "rr-dup-del")
		if _, err := pool.Exec(ctx, `UPDATE orders SET status = 'PICKED_UP', picked_up_at = now() WHERE id = $1`, order.ID); err != nil {
			t.Fatalf("set PICKED_UP: %v", err)
		}

		const n = 6
		start := make(chan struct{})
		errs := make([]error, n)
		var wg sync.WaitGroup
		for i := 0; i < n; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				<-start
				_, errs[idx] = store.RiderTransition(ctx, RiderTransitionParams{
					OrderID:     order.ID,
					From:        types.StatusPickedUp,
					To:          types.StatusDelivered,
					RiderID:     rider1,
					RiderCityID: actors.cityID,
				})
			}(i)
		}
		close(start)
		wg.Wait()

		var okCount, illegalCount int
		for _, err := range errs {
			switch {
			case err == nil:
				okCount++
			case errors.Is(err, ErrIllegalTransition):
				illegalCount++
			default:
				t.Fatalf("unexpected error: %v", err)
			}
		}
		if okCount != 1 || illegalCount != n-1 {
			t.Fatalf("okCount=%d illegalCount=%d, want 1 and %d", okCount, illegalCount, n-1)
		}
		var assignStatus string
		var endedAt *time.Time
		if err := pool.QueryRow(ctx, `SELECT status, ended_at FROM assignments WHERE id = $1`, aid).Scan(&assignStatus, &endedAt); err != nil {
			t.Fatalf("query assignment: %v", err)
		}
		if assignStatus != "COMPLETED" || endedAt == nil {
			t.Fatalf("assignment = (%s, %v), want (COMPLETED, non-nil)", assignStatus, endedAt)
		}
	})

	t.Run("rider1 PICKED_UP racing with revoke and reassign to rider2", func(t *testing.T) {
		order, aid1 := makeReadyAssignedOrder(t, pool, svc, actors, rider1, "rr-swap-race")
		start := make(chan struct{})
		var (
			pickupErr error
			swapErr   error
			swapped   bool
			wg        sync.WaitGroup
		)
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			_, pickupErr = store.RiderTransition(ctx, RiderTransitionParams{
				OrderID:     order.ID,
				From:        types.StatusReady,
				To:          types.StatusPickedUp,
				RiderID:     rider1,
				RiderCityID: actors.cityID,
			})
		}()
		go func() {
			defer wg.Done()
			<-start
			swapErr = postgres.RunInTx(ctx, pool, func(tx pgx.Tx) error {
				var status string
				var activeAID *string
				if err := tx.QueryRow(ctx, `SELECT status, active_assignment_id FROM orders WHERE id = $1 FOR UPDATE`, order.ID).Scan(&status, &activeAID); err != nil {
					return err
				}
				if status != "READY" || activeAID == nil || *activeAID != aid1 {
					return nil
				}
				if _, err := tx.Exec(ctx, `UPDATE assignments SET status = 'REVOKED', ended_at = now() WHERE id = $1 AND status = 'ACTIVE'`, aid1); err != nil {
					return err
				}
				var aid2 string
				if err := tx.QueryRow(ctx, `
					INSERT INTO assignments (order_id, rider_id, fencing_token, status, lease_expires_at)
					VALUES ($1, $2, 2, 'ACTIVE', now() + interval '5 minutes')
					RETURNING id`, order.ID, rider2).Scan(&aid2); err != nil {
					return err
				}
				if _, err := tx.Exec(ctx, `UPDATE orders SET active_assignment_id = $1, fencing_token = 2 WHERE id = $2`, aid2, order.ID); err != nil {
					return err
				}
				swapped = true
				return nil
			})
		}()
		close(start)
		wg.Wait()

		if swapErr != nil {
			t.Fatalf("swap tx error: %v", swapErr)
		}
		got, err := store.GetByID(ctx, order.ID)
		if err != nil {
			t.Fatalf("GetByID: %v", err)
		}
		if swapped {
			if !errors.Is(pickupErr, ErrRiderNotAssigned) {
				t.Fatalf("swap won so rider1 pickupErr = %v, want ErrRiderNotAssigned", pickupErr)
			}
			if got.Status != types.StatusReady || got.AssignedRiderID == nil || *got.AssignedRiderID != rider2 {
				t.Fatalf("swap won but order = (status=%s, rider=%v), want (READY, %s)", got.Status, got.AssignedRiderID, rider2)
			}
		} else {
			if pickupErr != nil {
				t.Fatalf("pickup won so pickupErr = %v, want nil", pickupErr)
			}
			if got.Status != types.StatusPickedUp || got.AssignedRiderID == nil || *got.AssignedRiderID != rider1 {
				t.Fatalf("pickup won but order = (status=%s, rider=%v), want (PICKED_UP, %s)", got.Status, got.AssignedRiderID, rider1)
			}
		}
	})
}
