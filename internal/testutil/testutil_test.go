package testutil

import (
	"context"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"
)

const helperEnv = "TOMATO_TESTUTIL_HELPER"

// TestHelperDB is run in a child test process by the failure-path tests. In a
// normal run it returns immediately.
func TestHelperDB(t *testing.T) {
	if os.Getenv(helperEnv) != "1" {
		return
	}
	DB(t)
}

// TestHelperRedis is run in a child test process by the failure-path tests. In
// a normal run it returns immediately.
func TestHelperRedis(t *testing.T) {
	if os.Getenv(helperEnv) != "1" {
		return
	}
	Redis(t)
}

func TestDB_Connects(t *testing.T) {
	pool := DB(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := pool.Ping(ctx); err != nil {
		t.Fatalf("Ping() error = %v", err)
	}
}

func TestRedis_Connects(t *testing.T) {
	client := Redis(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := client.Ping(ctx).Err(); err != nil {
		t.Fatalf("Ping() error = %v", err)
	}
}

func TestDB_UnsetFailsFastWithClearMessage(t *testing.T) {
	out, err := runHelper(t, "TestHelperDB", nil, "TOMATO_TEST_DATABASE_URL")
	assertHelperFailedClearly(t, out, err, "TOMATO_TEST_DATABASE_URL is not set", "make up")
}

func TestDB_UnreachableFailsFastWithClearMessage(t *testing.T) {
	env := map[string]string{
		"TOMATO_TEST_DATABASE_URL": "postgres://tomato:tomato@127.0.0.1:1/tomato?sslmode=disable&connect_timeout=1",
	}
	start := time.Now()
	out, err := runHelper(t, "TestHelperDB", env)
	elapsed := time.Since(start)
	assertHelperFailedClearly(t, out, err, "test database is unreachable", "TOMATO_TEST_DATABASE_URL", "make up")
	if elapsed > 8*time.Second {
		t.Fatalf("failing helper took %v, want fail fast", elapsed)
	}
}

func TestRedis_UnsetFailsFastWithClearMessage(t *testing.T) {
	out, err := runHelper(t, "TestHelperRedis", nil, "TOMATO_TEST_REDIS_ADDR")
	assertHelperFailedClearly(t, out, err, "TOMATO_TEST_REDIS_ADDR is not set", "make up")
}

func TestRedis_UnreachableFailsFastWithClearMessage(t *testing.T) {
	env := map[string]string{"TOMATO_TEST_REDIS_ADDR": "127.0.0.1:1"}
	start := time.Now()
	out, err := runHelper(t, "TestHelperRedis", env)
	elapsed := time.Since(start)
	assertHelperFailedClearly(t, out, err, "test Redis at 127.0.0.1:1 is unreachable", "TOMATO_TEST_REDIS_ADDR", "make up")
	if elapsed > 8*time.Second {
		t.Fatalf("failing helper took %v, want fail fast", elapsed)
	}
}

func assertHelperFailedClearly(t *testing.T, out string, err error, substrings ...string) {
	t.Helper()
	if err == nil {
		t.Fatalf("helper process succeeded, want failure; output:\n%s", out)
	}
	if strings.Contains(out, "--- SKIP") {
		t.Fatalf("helper skipped instead of failing; output:\n%s", out)
	}
	for _, want := range substrings {
		if !strings.Contains(out, want) {
			t.Fatalf("helper output missing %q:\n%s", want, out)
		}
	}
}

// runHelper runs one test from this package in a child test binary with the
// helper env var set, the given env overrides applied and the remove keys
// deleted from the environment.
func runHelper(t *testing.T, testName string, overrides map[string]string, remove ...string) (string, error) {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^"+testName+"$", "-test.count=1")

	keys := map[string]string{helperEnv: "1"}
	for k, v := range overrides {
		keys[k] = v
	}
	removed := map[string]bool{}
	for _, k := range remove {
		removed[strings.ToUpper(k)] = true
	}

	env := make([]string, 0, len(os.Environ())+len(keys))
	for _, kv := range os.Environ() {
		name, _, _ := strings.Cut(kv, "=")
		upper := strings.ToUpper(name)
		if removed[upper] {
			continue
		}
		skip := false
		for k := range keys {
			if strings.EqualFold(k, name) {
				skip = true
				break
			}
		}
		if skip {
			continue
		}
		env = append(env, kv)
	}
	for k, v := range keys {
		env = append(env, k+"="+v)
	}
	cmd.Env = env

	out, err := cmd.CombinedOutput()
	return string(out), err
}
