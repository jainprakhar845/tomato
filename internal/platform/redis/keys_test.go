package redis_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/jainprakhar845/tomato/internal/platform/redis"
	"github.com/jainprakhar845/tomato/internal/testutil"
)

func TestKeys_MatchPlan(t *testing.T) {
	tests := []struct {
		name string
		got  string
		want string
	}{
		{"geo riders", redis.GeoRidersKey("city-1"), "geo:riders:city-1"},
		{"ping", redis.PingKey("rider-1"), "ping:rider-1"},
		{"pos", redis.PosKey("rider-1"), "pos:rider-1"},
		{"orders of rider", redis.OrdersOfRiderKey("rider-1"), "orders_of:rider:rider-1"},
		{"order geo", redis.OrderGeoKey("order-1"), "ordergeo:order-1"},
		{"order events", redis.OrderEventsChannel("order-1"), "events:order:order-1"},
		{"dispatch stream", redis.DispatchReadyStream, "dispatch:ready"},
		{"order events pattern", redis.OrderEventsPattern, "events:order:*"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if tc.got != tc.want {
				t.Errorf("key = %q, want %q", tc.got, tc.want)
			}
		})
	}
}

func TestClient_PingReachable(t *testing.T) {
	client := testutil.Redis(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := client.Ping(ctx).Err(); err != nil {
		t.Fatalf("Ping() error = %v", err)
	}
}

func TestClient_PingUnreachableFailsFast(t *testing.T) {
	client := redis.NewClient("127.0.0.1:1")
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	start := time.Now()
	err := client.Ping(ctx).Err()
	elapsed := time.Since(start)
	if err == nil {
		t.Fatal("Ping() error = nil, want unreachable error")
	}
	if !strings.Contains(err.Error(), "connect") && !strings.Contains(err.Error(), "refused") {
		t.Logf("Ping() error = %v", err)
	}
	if elapsed > 7*time.Second {
		t.Fatalf("Ping() on unreachable Redis took %v, want fail fast", elapsed)
	}
}
