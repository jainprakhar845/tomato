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

	t.Run("completed assignment leaves AssignedRiderID nil until T14 decides", func(t *testing.T) {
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
