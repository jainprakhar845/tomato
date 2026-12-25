package postgres_test

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jainprakhar845/tomato/internal/platform/postgres"
	"github.com/jainprakhar845/tomato/internal/testutil"
)

func TestNewPool_EmptyDSN(t *testing.T) {
	pool, err := postgres.NewPool(context.Background(), "")
	if err == nil {
		pool.Close()
		t.Fatal("NewPool() error = nil, want error for empty DSN")
	}
	if !strings.Contains(err.Error(), "empty DSN") {
		t.Fatalf("error = %q, want empty DSN", err.Error())
	}
}

func TestNewPool_MalformedDSN(t *testing.T) {
	pool, err := postgres.NewPool(context.Background(), "postgres://tomato:tomato@localhost:notaport/tomato")
	if err == nil {
		pool.Close()
		t.Fatal("NewPool() error = nil, want parse error")
	}
	if !strings.Contains(err.Error(), "postgres:") {
		t.Fatalf("error = %q, want postgres context", err.Error())
	}
}

func TestNewPool_UnreachableFailsFast(t *testing.T) {
	dsn := "postgres://tomato:tomato@127.0.0.1:1/tomato?sslmode=disable&connect_timeout=1"
	start := time.Now()
	pool, err := postgres.NewPool(context.Background(), dsn)
	elapsed := time.Since(start)
	if err == nil {
		pool.Close()
		t.Fatal("NewPool() error = nil, want unreachable error")
	}
	if !strings.Contains(err.Error(), "ping") {
		t.Fatalf("error = %q, want it to mention ping", err.Error())
	}
	if elapsed > 8*time.Second {
		t.Fatalf("NewPool() on unreachable DB took %v, want fail fast", elapsed)
	}
}

func TestNewPool_Reachable(t *testing.T) {
	testutil.DB(t) // verifies env and reachability with clear failure message
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	pool, err := postgres.NewPool(ctx, os.Getenv("TOMATO_TEST_DATABASE_URL"))
	if err != nil {
		t.Fatalf("NewPool() error = %v", err)
	}
	defer pool.Close()
	if err := pool.Ping(ctx); err != nil {
		t.Fatalf("Ping() error = %v", err)
	}
}
