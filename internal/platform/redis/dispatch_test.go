package redis_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"github.com/jainprakhar845/tomato/internal/platform/redis"
	"github.com/jainprakhar845/tomato/internal/testutil"
)

func TestDispatchEnqueuer_EnqueueReady(t *testing.T) {
	client := testutil.Redis(t)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Capture the current tail so we only inspect messages written by this test.
	tail, err := client.XRevRangeN(ctx, redis.DispatchReadyStream, "+", "-", 1).Result()
	if err != nil {
		t.Fatalf("read stream tail: %v", err)
	}
	startID := "0-0"
	if len(tail) == 1 {
		startID = tail[0].ID
	}

	orderID := fmt.Sprintf("order-%d", time.Now().UnixNano())
	cityID := fmt.Sprintf("city-%d", time.Now().UnixNano())
	enqueuer := redis.NewDispatchEnqueuer(client)

	if err := enqueuer.EnqueueReady(ctx, orderID, cityID); err != nil {
		t.Fatalf("EnqueueReady: %v", err)
	}

	msgs, err := client.XRead(ctx, &goredis.XReadArgs{
		Streams: []string{redis.DispatchReadyStream, startID},
		Count:   20,
		Block:   -1,
	}).Result()
	if err != nil {
		t.Fatalf("XRead %s: %v", redis.DispatchReadyStream, err)
	}

	var matchedID string
	for _, stream := range msgs {
		for _, m := range stream.Messages {
			if m.Values["order_id"] == orderID {
				matchedID = m.ID
				if m.Values["city_id"] != cityID {
					t.Fatalf("job city_id = %v, want %q", m.Values["city_id"], cityID)
				}
			}
		}
	}
	if matchedID == "" {
		t.Fatalf("no job found on %s for order_id=%q", redis.DispatchReadyStream, orderID)
	}
	t.Cleanup(func() {
		cleanCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := client.XDel(cleanCtx, redis.DispatchReadyStream, matchedID).Err(); err != nil {
			t.Logf("cleanup xdel: %v", err)
		}
	})
}

func TestDispatchEnqueuer_WithStreamAndReclaimJobs(t *testing.T) {
	client := testutil.Redis(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	stream := fmt.Sprintf("dispatch:test:reclaim:%d", time.Now().UnixNano())
	group := fmt.Sprintf("workers:test:reclaim:%d", time.Now().UnixNano())
	t.Cleanup(func() { _ = client.Del(context.Background(), stream).Err() })

	enq := redis.NewDispatchEnqueuer(client).WithStream(stream)
	consumer := redis.NewDispatchConsumer(client)
	if err := consumer.EnsureGroup(ctx, stream, group); err != nil {
		t.Fatalf("EnsureGroup: %v", err)
	}

	// Empty stream returns no jobs and cursor "0-0".
	empty, next, err := consumer.ReclaimJobs(ctx, stream, group, "reclaimer", "0-0", 10*time.Millisecond, 10)
	if err != nil || len(empty) != 0 || next != "0-0" {
		t.Fatalf("empty ReclaimJobs = (%v, %q, %v), want ([], \"0-0\", nil)", empty, next, err)
	}

	if err := enq.EnqueueReady(ctx, "ord-1", "city-1"); err != nil {
		t.Fatalf("EnqueueReady: %v", err)
	}
	read, err := consumer.ReadJobs(ctx, stream, group, "dead-consumer", 1, 50*time.Millisecond)
	if err != nil || len(read) != 1 {
		t.Fatalf("ReadJobs = (%+v, %v), want 1", read, err)
	}

	// Message idle less than minIdle is not reclaimed.
	early, _, err := consumer.ReclaimJobs(ctx, stream, group, "reclaimer", "0-0", 10*time.Second, 10)
	if err != nil || len(early) != 0 {
		t.Fatalf("early ReclaimJobs = (%+v, %v), want 0", early, err)
	}

	time.Sleep(40 * time.Millisecond)
	reclaimed, next, err := consumer.ReclaimJobs(ctx, stream, group, "reclaimer", "0-0", 25*time.Millisecond, 10)
	if err != nil {
		t.Fatalf("ReclaimJobs: %v", err)
	}
	if len(reclaimed) != 1 || reclaimed[0].MessageID != read[0].MessageID || reclaimed[0].OrderID != "ord-1" || reclaimed[0].CityID != "city-1" {
		t.Fatalf("reclaimed = %+v, want %+v", reclaimed, read)
	}
	if next != "0-0" {
		t.Fatalf("next cursor = %q, want \"0-0\"", next)
	}

	// Failure cases.
	var nilConsumer *redis.DispatchConsumer
	if _, _, err := nilConsumer.ReclaimJobs(ctx, stream, group, "r", "0-0", 0, 1); err == nil {
		t.Fatal("expected error for nil consumer")
	}
	if _, _, err := consumer.ReclaimJobs(ctx, "", group, "r", "0-0", 0, 1); err == nil {
		t.Fatal("expected error for empty stream")
	}
	if _, _, err := consumer.ReclaimJobs(ctx, stream, group, "r", "0-0", -time.Second, 1); err == nil {
		t.Fatal("expected error for negative minIdle")
	}
	if _, _, err := consumer.ReclaimJobs(ctx, stream, "missing-group", "r", "0-0", 0, 1); !errors.Is(err, redis.ErrNoGroup) {
		t.Fatalf("missing group err = %v, want ErrNoGroup", err)
	}
	canceled, cancelNow := context.WithCancel(context.Background())
	cancelNow()
	if _, _, err := consumer.ReclaimJobs(canceled, stream, group, "r", "0-0", 0, 1); err == nil {
		t.Fatal("expected error for cancelled context")
	}
}

func TestDispatchEnqueuer_FailureCases(t *testing.T) {
	t.Run("nil enqueuer returns error", func(t *testing.T) {
		var e *redis.DispatchEnqueuer
		if err := e.EnqueueReady(context.Background(), "ord-1", "city-1"); err == nil {
			t.Fatal("expected error for nil enqueuer")
		}
	})

	t.Run("nil client returns error", func(t *testing.T) {
		e := redis.NewDispatchEnqueuer(nil)
		if err := e.EnqueueReady(context.Background(), "ord-1", "city-1"); err == nil {
			t.Fatal("expected error for nil client")
		}
	})

	t.Run("empty order_id or city_id returns error", func(t *testing.T) {
		e := redis.NewDispatchEnqueuer(redis.NewClient("127.0.0.1:0"))
		if err := e.EnqueueReady(context.Background(), "", "city-1"); err == nil {
			t.Fatal("expected error for empty order_id")
		}
		if err := e.EnqueueReady(context.Background(), "ord-1", "   "); err == nil {
			t.Fatal("expected error for blank city_id")
		}
	})

	t.Run("cancelled context returns error", func(t *testing.T) {
		testutil.Redis(t)
		client := redis.NewClient(os.Getenv("TOMATO_TEST_REDIS_ADDR"))
		t.Cleanup(func() { _ = client.Close() })
		e := redis.NewDispatchEnqueuer(client)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		if err := e.EnqueueReady(ctx, "ord-1", "city-1"); err == nil {
			t.Fatal("expected error for cancelled context")
		}
	})

	t.Run("unreachable redis returns error", func(t *testing.T) {
		client := goredis.NewClient(&goredis.Options{
			Addr:        "127.0.0.1:1",
			DialTimeout: 200 * time.Millisecond,
			MaxRetries:  0,
		})
		t.Cleanup(func() { _ = client.Close() })
		e := redis.NewDispatchEnqueuer(client)
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := e.EnqueueReady(ctx, "ord-1", "city-1"); err == nil {
			t.Fatal("expected error for unreachable redis")
		}
	})
}
