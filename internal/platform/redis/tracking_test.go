package redis_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"github.com/jainprakhar845/tomato/internal/platform/redis"
	"github.com/jainprakhar845/tomato/internal/testutil"
)

func trackingTestKeys(t *testing.T, client *goredis.Client) (riderID, orderID string) {
	t.Helper()
	suffix := fmt.Sprintf("%d", time.Now().UnixNano())
	riderID, orderID = "track-rider-"+suffix, "track-order-"+suffix
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = client.Del(ctx,
			redis.OrdersOfRiderKey(riderID),
			redis.OrderGeoKey(orderID),
			redis.PosKey(riderID),
		).Err()
	})
	return riderID, orderID
}

func TestTrackingStore_AddUpdateListRemoveClear(t *testing.T) {
	client := testutil.Redis(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	riderID, orderID := trackingTestKeys(t, client)
	store := redis.NewTrackingStore(client).WithOrderGeoTTL(120 * time.Second).WithOrderGeoTTL(0)

	// Missing hash: UpdateOrderGeoStatus must NOT create a partial hash.
	updated, err := store.UpdateOrderGeoStatus(ctx, orderID, "PICKED_UP")
	if err != nil {
		t.Fatalf("UpdateOrderGeoStatus missing: %v", err)
	}
	if updated {
		t.Fatal("UpdateOrderGeoStatus missing returned true, want false")
	}
	exists, err := client.Exists(ctx, redis.OrderGeoKey(orderID)).Result()
	if err != nil {
		t.Fatalf("Exists ordergeo: %v", err)
	}
	if exists != 0 {
		t.Fatalf("UpdateOrderGeoStatus created partial hash for missing ordergeo")
	}

	wantGeo := redis.OrderGeo{
		RestLat: 12.9716,
		RestLng: 77.5946,
		DestLat: 12.9800,
		DestLng: 77.6100,
		Status:  "READY",
	}
	if err := store.AddRiderOrder(ctx, riderID, orderID, wantGeo); err != nil {
		t.Fatalf("AddRiderOrder: %v", err)
	}

	ttl, err := client.TTL(ctx, redis.OrderGeoKey(orderID)).Result()
	if err != nil {
		t.Fatalf("TTL ordergeo: %v", err)
	}
	if ttl <= 100*time.Second || ttl > 120*time.Second {
		t.Fatalf("ordergeo TTL = %v, want (100s, 120s]", ttl)
	}

	items, err := store.ListRiderOrdersWithGeo(ctx, riderID)
	if err != nil {
		t.Fatalf("ListRiderOrdersWithGeo: %v", err)
	}
	if len(items) != 1 || items[0].OrderID != orderID || !items[0].HasGeo || items[0].Geo != wantGeo {
		t.Fatalf("items = %#v, want single matching order with HasGeo=true", items)
	}

	// Update existing ordergeo status.
	updated, err = store.UpdateOrderGeoStatus(ctx, orderID, "PICKED_UP")
	if err != nil {
		t.Fatalf("UpdateOrderGeoStatus existing: %v", err)
	}
	if !updated {
		t.Fatal("UpdateOrderGeoStatus existing returned false, want true")
	}
	gotGeo, found, err := store.GetOrderGeo(ctx, orderID)
	if err != nil || !found {
		t.Fatalf("GetOrderGeo = (%#v, %v, %v), want found", gotGeo, found, err)
	}
	if gotGeo.Status != "PICKED_UP" || gotGeo.RestLat != wantGeo.RestLat || gotGeo.DestLng != wantGeo.DestLng {
		t.Fatalf("updated geo = %#v", gotGeo)
	}

	// RemoveRiderOrder removes only orders_of:, leaving ordergeo: intact.
	if err := store.RemoveRiderOrder(ctx, riderID, orderID); err != nil {
		t.Fatalf("RemoveRiderOrder: %v", err)
	}
	members, err := client.SMembers(ctx, redis.OrdersOfRiderKey(riderID)).Result()
	if err != nil {
		t.Fatalf("SMembers: %v", err)
	}
	if len(members) != 0 {
		t.Fatalf("orders_of members after RemoveRiderOrder = %v, want empty", members)
	}
	if _, found, err := store.GetOrderGeo(ctx, orderID); err != nil || !found {
		t.Fatalf("ordergeo should remain after RemoveRiderOrder: found=%v err=%v", found, err)
	}

	// Re-add and verify ClearOrderTracking removes both keys.
	if err := store.AddRiderOrder(ctx, riderID, orderID, wantGeo); err != nil {
		t.Fatalf("re-AddRiderOrder: %v", err)
	}
	if err := store.ClearOrderTracking(ctx, riderID, orderID); err != nil {
		t.Fatalf("ClearOrderTracking: %v", err)
	}
	members, err = client.SMembers(ctx, redis.OrdersOfRiderKey(riderID)).Result()
	if err != nil {
		t.Fatalf("SMembers after clear: %v", err)
	}
	if len(members) != 0 {
		t.Fatalf("orders_of members after clear = %v, want empty", members)
	}
	if _, found, err := store.GetOrderGeo(ctx, orderID); err != nil || found {
		t.Fatalf("ordergeo should be deleted after ClearOrderTracking: found=%v err=%v", found, err)
	}
}

func TestTrackingStore_ListRiderOrdersWithGeo_MissingOrIncompleteOrderGeo(t *testing.T) {
	client := testutil.Redis(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	riderID, orderID := trackingTestKeys(t, client)
	incompleteID := orderID + "-inc"
	t.Cleanup(func() {
		cleanCtx, cleanCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cleanCancel()
		_ = client.Del(cleanCtx, redis.OrderGeoKey(incompleteID)).Err()
	})

	if err := client.SAdd(ctx, redis.OrdersOfRiderKey(riderID), orderID, incompleteID).Err(); err != nil {
		t.Fatalf("SAdd: %v", err)
	}
	if err := client.HSet(ctx, redis.OrderGeoKey(incompleteID), "rest_lat", "12.97", "status", "READY").Err(); err != nil {
		t.Fatalf("HSet incomplete: %v", err)
	}

	store := redis.NewTrackingStore(client)
	items, err := store.ListRiderOrdersWithGeo(ctx, riderID)
	if err != nil {
		t.Fatalf("ListRiderOrdersWithGeo: %v", err)
	}
	if len(items) != 2 {
		t.Fatalf("len(items) = %d, want 2", len(items))
	}
	for _, it := range items {
		if it.HasGeo {
			t.Fatalf("item %#v unexpectedly had HasGeo=true", it)
		}
	}
}

func TestTrackingStore_GetRiderPos(t *testing.T) {
	client := testutil.Redis(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	riderID, _ := trackingTestKeys(t, client)
	store := redis.NewTrackingStore(client)

	if _, found, err := store.GetRiderPos(ctx, riderID); err != nil || found {
		t.Fatalf("missing pos = (found=%v, err=%v), want (false, nil)", found, err)
	}

	// Corrupt/incomplete pos hash must report found=false rather than fabricating values.
	if err := client.HSet(ctx, redis.PosKey(riderID), "lat", "12.97", "lng", "77.59").Err(); err != nil {
		t.Fatalf("HSet incomplete pos: %v", err)
	}
	if _, found, err := store.GetRiderPos(ctx, riderID); err != nil || found {
		t.Fatalf("incomplete pos = (found=%v, err=%v), want (false, nil)", found, err)
	}

	if err := client.HSet(ctx, redis.PosKey(riderID), "lat", "12.9716", "lng", "77.5946", "ts", "1700000000123").Err(); err != nil {
		t.Fatalf("HSet pos: %v", err)
	}
	pos, found, err := store.GetRiderPos(ctx, riderID)
	if err != nil || !found {
		t.Fatalf("valid pos = (%#v, %v, %v), want found", pos, found, err)
	}
	if pos.Lat != 12.9716 || pos.Lng != 77.5946 || pos.TS != 1700000000123 {
		t.Fatalf("pos = %#v, want (12.9716, 77.5946, 1700000000123)", pos)
	}
}

func TestTrackingStore_ValidationAndNilClient(t *testing.T) {
	ctx := context.Background()
	var nilStore *redis.TrackingStore
	validGeo := redis.OrderGeo{RestLat: 12, RestLng: 77, DestLat: 13, DestLng: 78, Status: "READY"}
	if err := nilStore.AddRiderOrder(ctx, "r", "o", validGeo); err == nil {
		t.Fatal("expected error for nil store")
	}

	client := testutil.Redis(t)
	store := redis.NewTrackingStore(client)
	cases := []struct {
		name string
		err  error
	}{
		{"empty rider", store.AddRiderOrder(ctx, " ", "o", validGeo)},
		{"empty order", store.AddRiderOrder(ctx, "r", "", validGeo)},
		{"bad rest lat", store.AddRiderOrder(ctx, "r", "o", redis.OrderGeo{RestLat: 95, RestLng: 77, DestLat: 13, DestLng: 78, Status: "READY"})},
		{"bad dest lng", store.AddRiderOrder(ctx, "r", "o", redis.OrderGeo{RestLat: 12, RestLng: 77, DestLat: 13, DestLng: 181, Status: "READY"})},
		{"empty geo status", store.AddRiderOrder(ctx, "r", "o", redis.OrderGeo{RestLat: 12, RestLng: 77, DestLat: 13, DestLng: 78, Status: " "})},
		{"update empty order", func() error { _, err := store.UpdateOrderGeoStatus(ctx, "", "PICKED_UP"); return err }()},
		{"update empty status", func() error { _, err := store.UpdateOrderGeoStatus(ctx, "o", ""); return err }()},
		{"remove empty rider", store.RemoveRiderOrder(ctx, "", "o")},
		{"clear empty order", store.ClearOrderTracking(ctx, "r", "")},
		{"delete empty order", store.DeleteOrderGeo(ctx, "")},
		{"list empty rider", func() error { _, err := store.ListRiderOrdersWithGeo(ctx, ""); return err }()},
		{"get pos empty rider", func() error { _, _, err := store.GetRiderPos(ctx, ""); return err }()},
		{"publish empty order", store.PublishOrderEvent(ctx, "", []byte("{}"))},
	}
	for _, tc := range cases {
		if tc.err == nil {
			t.Errorf("%s: expected error, got nil", tc.name)
		}
	}

	// Verify PublishOrderEvent actually delivers via Redis pub/sub.
	_, orderID := trackingTestKeys(t, client)
	sub := client.Subscribe(ctx, redis.OrderEventsChannel(orderID))
	defer sub.Close()
	if _, err := sub.Receive(ctx); err != nil {
		t.Fatalf("Subscribe Receive: %v", err)
	}
	if err := store.PublishOrderEvent(ctx, orderID, []byte(`{"type":"status","data":{}}`)); err != nil {
		t.Fatalf("PublishOrderEvent: %v", err)
	}
	select {
	case msg := <-sub.Channel():
		if msg == nil || msg.Payload != `{"type":"status","data":{}}` {
			t.Fatalf("received msg = %#v, want published payload", msg)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for published event")
	}
}

func TestTrackingStore_ScanOrdersOfRidersAndOrderGeoIDs(t *testing.T) {
	var nilStore *redis.TrackingStore
	if _, err := nilStore.ScanOrdersOfRiders(context.Background(), 10); err == nil {
		t.Fatal("expected error for nil store on ScanOrdersOfRiders")
	}
	if _, err := nilStore.ScanOrderGeoIDs(context.Background(), 10); err == nil {
		t.Fatal("expected error for nil store on ScanOrderGeoIDs")
	}

	client := testutil.Redis(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	riderID, orderID := trackingTestKeys(t, client)
	geo := redis.OrderGeo{RestLat: 12.97, RestLng: 77.59, DestLat: 12.98, DestLng: 77.60, Status: "READY"}
	store := redis.NewTrackingStore(client)
	if err := store.AddRiderOrder(ctx, riderID, orderID, geo); err != nil {
		t.Fatalf("AddRiderOrder: %v", err)
	}

	riderSets, err := store.ScanOrdersOfRiders(ctx, 10)
	if err != nil {
		t.Fatalf("ScanOrdersOfRiders: %v", err)
	}
	var foundRider bool
	for _, rs := range riderSets {
		if rs.RiderID == riderID {
			foundRider = len(rs.OrderIDs) == 1 && rs.OrderIDs[0] == orderID
		}
	}
	if !foundRider {
		t.Fatalf("ScanOrdersOfRiders did not contain (%s, [%s]): %+v", riderID, orderID, riderSets)
	}

	geoIDs, err := store.ScanOrderGeoIDs(ctx, 10)
	if err != nil {
		t.Fatalf("ScanOrderGeoIDs: %v", err)
	}
	var foundGeo bool
	for _, id := range geoIDs {
		if id == orderID {
			foundGeo = true
			break
		}
	}
	if !foundGeo {
		t.Fatalf("ScanOrderGeoIDs did not contain %s: %v", orderID, geoIDs)
	}
}
