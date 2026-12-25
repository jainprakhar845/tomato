package redis_test

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jainprakhar845/tomato/internal/platform/redis"
	"github.com/jainprakhar845/tomato/internal/testutil"
)

func TestOpen_Reachable(t *testing.T) {
	testutil.Redis(t) // verifies env and reachability with a clear failure message
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	client, err := redis.Open(ctx, os.Getenv("TOMATO_TEST_REDIS_ADDR"))
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer client.Close()
	if err := client.Ping(ctx).Err(); err != nil {
		t.Fatalf("Ping() after Open() error = %v", err)
	}
}

func TestOpen_UnreachableFailsFastAndNamesAddress(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	start := time.Now()
	client, err := redis.Open(ctx, "127.0.0.1:1")
	elapsed := time.Since(start)
	if err == nil {
		if client != nil {
			client.Close()
		}
		t.Fatal("Open() error = nil, want unreachable error")
	}
	if client != nil {
		client.Close()
		t.Fatal("Open() returned a client together with an error, want nil")
	}
	if !strings.Contains(err.Error(), "redis: ping 127.0.0.1:1") {
		t.Fatalf("error = %q, want it to name the address", err.Error())
	}
	if elapsed > 7*time.Second {
		t.Fatalf("Open() on unreachable Redis took %v, want fail fast", elapsed)
	}
}

func TestOpen_RespectsContext(t *testing.T) {
	testutil.Redis(t) // a reachable Redis, so only the context can fail the ping
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	client, err := redis.Open(ctx, os.Getenv("TOMATO_TEST_REDIS_ADDR"))
	if err == nil {
		client.Close()
		t.Fatal("Open() with a cancelled context error = nil, want error")
	}
	if client != nil {
		client.Close()
		t.Fatal("Open() returned a client together with an error, want nil")
	}
	if !strings.Contains(err.Error(), "context canceled") {
		t.Fatalf("error = %q, want it to mention the cancelled context", err.Error())
	}
}
