// Package testutil provides shared helpers for integration tests.
//
// Integration tests never skip: if the test database or Redis is not
// configured or not reachable, the helpers fail the test immediately with a
// message that says to run `make up`.
package testutil

import (
	"context"
	"fmt"
	"os"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	goredis "github.com/redis/go-redis/v9"

	"github.com/jainprakhar845/tomato/internal/platform/postgres"
	"github.com/jainprakhar845/tomato/internal/platform/redis"
)

// DB returns a pool connected to TOMATO_TEST_DATABASE_URL. The pool is closed
// automatically when the test finishes. Missing or unreachable configuration
// fails the test immediately with a clear message; it never skips.
func DB(t testing.TB) *pgxpool.Pool {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), postgres.ConnectTimeout)
	defer cancel()

	pool, err := openTestDB(ctx, os.Getenv("TOMATO_TEST_DATABASE_URL"))
	if err != nil {
		t.Fatalf("%v; run `make up` and set TOMATO_TEST_DATABASE_URL to the test Postgres DSN", err)
	}
	t.Cleanup(pool.Close)
	return pool
}

// Redis returns a client connected to TOMATO_TEST_REDIS_ADDR. The client is
// closed automatically when the test finishes. Missing or unreachable
// configuration fails the test immediately with a clear message; it never
// skips.
func Redis(t testing.TB) *goredis.Client {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), postgres.ConnectTimeout)
	defer cancel()

	client, err := openTestRedis(ctx, os.Getenv("TOMATO_TEST_REDIS_ADDR"))
	if err != nil {
		t.Fatalf("%v; run `make up` and set TOMATO_TEST_REDIS_ADDR to the test Redis address", err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return client
}

func openTestDB(ctx context.Context, dsn string) (*pgxpool.Pool, error) {
	if dsn == "" {
		return nil, fmt.Errorf("TOMATO_TEST_DATABASE_URL is not set")
	}
	pool, err := postgres.NewPool(ctx, dsn)
	if err != nil {
		return nil, fmt.Errorf("TOMATO_TEST_DATABASE_URL is set but the test database is unreachable: %w", err)
	}
	return pool, nil
}

func openTestRedis(ctx context.Context, addr string) (*goredis.Client, error) {
	if addr == "" {
		return nil, fmt.Errorf("TOMATO_TEST_REDIS_ADDR is not set")
	}
	client := redis.NewClient(addr)
	if err := client.Ping(ctx).Err(); err != nil {
		_ = client.Close()
		return nil, fmt.Errorf("TOMATO_TEST_REDIS_ADDR is set but the test Redis at %s is unreachable: %w", addr, err)
	}
	return client, nil
}
