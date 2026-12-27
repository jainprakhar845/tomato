package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/jainprakhar845/tomato/internal/platform/postgres"
	"github.com/jainprakhar845/tomato/internal/testutil"
)

const unreachableDSN = "postgres://tomato:tomato@127.0.0.1:1/tomato?sslmode=disable&connect_timeout=1"

func TestRun_MigrateWithoutDatabaseURLFails(t *testing.T) {
	t.Setenv("DATABASE_URL", "")

	var stdout, stderr bytes.Buffer
	code := run([]string{"--migrate"}, &stdout, &stderr)

	if code != 1 {
		t.Fatalf("exit code = %d, want 1; stdout=%q stderr=%q", code, stdout.String(), stderr.String())
	}
	if !strings.Contains(stderr.String(), "DATABASE_URL is required") {
		t.Fatalf("stderr = %q, want it to name DATABASE_URL", stderr.String())
	}
	if stdout.Len() != 0 {
		t.Fatalf("stdout = %q, want empty", stdout.String())
	}
}

func TestRun_ServeWithoutConfigFails(t *testing.T) {
	t.Setenv("DATABASE_URL", "")
	t.Setenv("JWT_SECRET", "")

	var stdout, stderr bytes.Buffer
	code := run(nil, &stdout, &stderr)

	if code != 1 {
		t.Fatalf("exit code = %d, want 1; stderr=%q", code, stderr.String())
	}
	if !strings.Contains(stderr.String(), "tomato: config:") {
		t.Fatalf("stderr = %q, want a config error", stderr.String())
	}
}

func TestRun_ServeRefusesToStartWithoutPostgres(t *testing.T) {
	t.Setenv("DATABASE_URL", unreachableDSN)
	t.Setenv("JWT_SECRET", "test-secret")

	var stdout, stderr bytes.Buffer
	code := run(nil, &stdout, &stderr)

	if code != 1 {
		t.Fatalf("exit code = %d, want 1; stderr=%q", code, stderr.String())
	}
	if !strings.Contains(stderr.String(), "postgres: ping") {
		t.Fatalf("stderr = %q, want a postgres ping error", stderr.String())
	}
	if stdout.Len() != 0 {
		t.Fatalf("stdout = %q, want no ready message", stdout.String())
	}
}

// The normal startup must not depend on Postgres alone: with a reachable
// database and an unreachable Redis the process has to refuse to start.
func TestRun_ServeRefusesToStartWithoutRedis(t *testing.T) {
	testutil.DB(t) // verifies the test database is configured and reachable
	t.Setenv("DATABASE_URL", os.Getenv("TOMATO_TEST_DATABASE_URL"))
	t.Setenv("JWT_SECRET", "test-secret")
	t.Setenv("REDIS_ADDR", "127.0.0.1:1")

	var stdout, stderr bytes.Buffer
	code := run(nil, &stdout, &stderr)

	if code != 1 {
		t.Fatalf("exit code = %d, want 1; stderr=%q", code, stderr.String())
	}
	if !strings.Contains(stderr.String(), "redis: ping 127.0.0.1:1") {
		t.Fatalf("stderr = %q, want a redis ping error naming the address", stderr.String())
	}
	if strings.Contains(stderr.String(), "postgres") {
		t.Fatalf("stderr = %q, postgres is reachable and must not be reported", stderr.String())
	}
	if stdout.Len() != 0 {
		t.Fatalf("stdout = %q, want no ready message", stdout.String())
	}
}

// A normal start applies the pending migrations, serves /healthz, reports
// ready on stdout and exits cleanly when its context is cancelled; a second
// start against the same database is a no-op and also reports ready.
func TestRun_ServeReadyAppliesMigrationsIdempotently(t *testing.T) {
	testutil.Redis(t) // verifies the test Redis is configured and reachable
	t.Setenv("DATABASE_URL", scopedTestDSN(t))
	t.Setenv("JWT_SECRET", "test-secret")
	t.Setenv("REDIS_ADDR", os.Getenv("TOMATO_TEST_REDIS_ADDR"))

	for start := 1; start <= 2; start++ {
		t.Setenv("HTTP_ADDR", freeHTTPAddr(t))
		var stdout bytes.Buffer
		_, stop := startTestServer(t, &stdout)

		if err := stop(); err != nil {
			t.Fatalf("start %d: serve returned error: %v", start, err)
		}
		if !strings.Contains(stdout.String(), "tomato: ready") {
			t.Fatalf("start %d: stdout = %q, want a ready message", start, stdout.String())
		}
		if got := countMigrations(t, os.Getenv("DATABASE_URL")); got != 5 {
			t.Fatalf("start %d: schema_migrations rows = %d, want 5", start, got)
		}
	}
}

// freeHTTPAddr returns a loopback address whose port was free a moment ago.
func freeHTTPAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve local port: %v", err)
	}
	addr := ln.Addr().String()
	if err := ln.Close(); err != nil {
		t.Fatalf("release local port: %v", err)
	}
	return addr
}

// startTestServer runs serve in the background and waits until GET /healthz
// answers 200 with an empty body. stop cancels the context and returns serve's
// result; it is safe to call more than once.
func startTestServer(t *testing.T, stdout io.Writer) (baseURL string, stop func() error) {
	t.Helper()

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		// Use role=api so HTTP server tests never join the shared dispatch:ready
		// consumer group "workers" and steal jobs from other test packages.
		done <- serveWithOptions(ctx, stdout, serveOptions{role: roleAPI})
	}()

	var once sync.Once
	var stopErr error
	stop = func() error {
		once.Do(func() {
			cancel()
			select {
			case stopErr = <-done:
			case <-time.After(15 * time.Second):
				stopErr = fmt.Errorf("serve did not stop within the timeout")
			}
		})
		return stopErr
	}
	t.Cleanup(func() { _ = stop() })

	baseURL = "http://" + os.Getenv("HTTP_ADDR")
	client := &http.Client{Timeout: time.Second}
	deadline := time.Now().Add(15 * time.Second)
	var lastErr error
	for time.Now().Before(deadline) {
		resp, err := client.Get(baseURL + "/healthz")
		if err == nil {
			body, readErr := io.ReadAll(resp.Body)
			closeErr := resp.Body.Close()
			switch {
			case readErr != nil:
				lastErr = fmt.Errorf("read /healthz body: %w", readErr)
			case closeErr != nil:
				lastErr = fmt.Errorf("close /healthz body: %w", closeErr)
			case resp.StatusCode != http.StatusOK:
				lastErr = fmt.Errorf("GET /healthz status = %d, body=%q", resp.StatusCode, body)
			case len(body) != 0:
				t.Fatalf("GET /healthz body = %q, want empty", body)
			default:
				return baseURL, stop
			}
		} else {
			lastErr = err
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("GET /healthz did not become ready: %v", lastErr)
	return "", nil
}

func TestRun_UnknownFlagIsUsageError(t *testing.T) {
	var stdout, stderr bytes.Buffer
	if code := run([]string{"--no-such-flag"}, &stdout, &stderr); code != 2 {
		t.Fatalf("exit code = %d, want 2; stderr=%q", code, stderr.String())
	}
}

func TestRun_RoleAndWorkersFlagValidation(t *testing.T) {
	for _, args := range [][]string{
		{"--role=bogus"},
		{"--workers=-1"},
	} {
		var stdout, stderr bytes.Buffer
		if code := run(args, &stdout, &stderr); code != 2 {
			t.Fatalf("run(%v) exit code = %d, want 2; stderr=%q", args, code, stderr.String())
		}
	}
}

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func TestServe_WorkerRoleStartsWithoutHTTPListener(t *testing.T) {
	testutil.Redis(t)
	t.Setenv("DATABASE_URL", scopedTestDSN(t))
	t.Setenv("JWT_SECRET", "test-secret")
	t.Setenv("REDIS_ADDR", os.Getenv("TOMATO_TEST_REDIS_ADDR"))
	t.Setenv("HTTP_ADDR", "invalid-addr:99999")

	ctx, cancel := context.WithCancel(context.Background())
	var stdout syncBuffer
	done := make(chan error, 1)
	go func() {
		done <- serveWithOptions(ctx, &stdout, serveOptions{role: roleWorker, workers: 2})
	}()

	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		if strings.Contains(stdout.String(), "role=worker, workers=2") {
			cancel()
			if err := <-done; err != nil {
				t.Fatalf("worker serve returned error: %v", err)
			}
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	cancel()
	<-done
	t.Fatalf("worker role did not report ready; stdout=%q", stdout.String())
}

// Two instances starting at the same moment against the same database both
// succeed: the migration advisory lock serializes them.
func TestStartup_TwoConcurrentInstancesBothSucceed(t *testing.T) {
	testutil.Redis(t) // verifies the test Redis is configured and reachable
	dsn := scopedTestDSN(t)
	t.Setenv("DATABASE_URL", dsn)
	t.Setenv("JWT_SECRET", "test-secret")
	t.Setenv("REDIS_ADDR", os.Getenv("TOMATO_TEST_REDIS_ADDR"))

	const instances = 2
	start := make(chan struct{})
	errs := make(chan error, instances)
	for i := 0; i < instances; i++ {
		go func() {
			<-start
			_, pool, client, err := startup(context.Background())
			if err != nil {
				errs <- err
				return
			}
			client.Close()
			pool.Close()
			errs <- nil
		}()
	}
	close(start)

	for i := 0; i < instances; i++ {
		if err := <-errs; err != nil {
			t.Errorf("concurrent startup error = %v", err)
		}
	}
	if got := countMigrations(t, dsn); got != 5 {
		t.Fatalf("schema_migrations rows = %d, want 5", got)
	}
}

func TestRun_HelpExitsZero(t *testing.T) {
	var stdout, stderr bytes.Buffer
	if code := run([]string{"-h"}, &stdout, &stderr); code != 0 {
		t.Fatalf("exit code = %d, want 0; stderr=%q", code, stderr.String())
	}
}

func TestRun_EvalRoutesGatedByEnvFlag(t *testing.T) {
	testutil.Redis(t)
	t.Setenv("DATABASE_URL", scopedTestDSN(t))
	t.Setenv("JWT_SECRET", "test-secret")
	t.Setenv("REDIS_ADDR", os.Getenv("TOMATO_TEST_REDIS_ADDR"))

	t.Run("disabled returns 404", func(t *testing.T) {
		t.Setenv("EVAL_ENABLED", "false")
		t.Setenv("HTTP_ADDR", freeHTTPAddr(t))
		var stdout bytes.Buffer
		baseURL, stop := startTestServer(t, &stdout)
		defer func() { _ = stop() }()

		client := &http.Client{Timeout: 5 * time.Second}
		for _, path := range []string{"/api/eval/actors", "/api/eval/admin"} {
			resp, err := client.Post(baseURL+path, "application/json", strings.NewReader(`{}`))
			if err != nil {
				t.Fatalf("POST %s: %v", path, err)
			}
			_ = resp.Body.Close()
			if resp.StatusCode != http.StatusNotFound {
				t.Fatalf("POST %s status = %d, want 404 when EVAL_ENABLED=false", path, resp.StatusCode)
			}
		}
	})

	t.Run("enabled mounts eval admin", func(t *testing.T) {
		t.Setenv("EVAL_ENABLED", "true")
		t.Setenv("HTTP_ADDR", freeHTTPAddr(t))
		var stdout bytes.Buffer
		baseURL, stop := startTestServer(t, &stdout)
		defer func() { _ = stop() }()

		client := &http.Client{Timeout: 5 * time.Second}
		resp, err := client.Post(baseURL+"/api/eval/admin", "application/json", nil)
		if err != nil {
			t.Fatalf("POST /api/eval/admin: %v", err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("POST /api/eval/admin status = %d, want 200 when EVAL_ENABLED=true", resp.StatusCode)
		}
	})
}

// scopedTestDSN returns the test DSN pointed at a schema created for this
// test, so the migrations a start applies never touch another test's tables
// or the development schema. The schema is dropped when the test finishes.
func scopedTestDSN(t *testing.T) string {
	t.Helper()
	base := testutil.DB(t)
	raw := os.Getenv("TOMATO_TEST_DATABASE_URL")

	u, err := url.Parse(raw)
	if err != nil || u.Scheme == "" {
		t.Fatalf("TOMATO_TEST_DATABASE_URL must be a postgres:// URL for this test, got %q", raw)
	}

	schema := fmt.Sprintf("cmd_tomato_test_%d_%d", os.Getpid(), time.Now().UnixNano())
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

	query := u.Query()
	query.Set("search_path", schema)
	u.RawQuery = query.Encode()
	return u.String()
}

func countMigrations(t *testing.T, dsn string) int {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	pool, err := postgres.NewPool(ctx, dsn)
	if err != nil {
		t.Fatalf("open %s: %v", dsn, err)
	}
	defer pool.Close()

	var n int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM schema_migrations").Scan(&n); err != nil {
		t.Fatalf("count schema_migrations: %v", err)
	}
	return n
}
