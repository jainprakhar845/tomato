package config

import (
	"strings"
	"testing"
	"time"
)

var allEnvVars = []string{
	"DATABASE_URL",
	"TOMATO_TEST_DATABASE_URL",
	"TOMATO_TEST_REDIS_ADDR",
	"REDIS_ADDR",
	"HTTP_ADDR",
	"JWT_SECRET",
	"WEBHOOK_SECRET",
	"EVAL_ENABLED",
	"WORKER_COUNT",
	"OFFER_TTL_SECONDS",
	"OFFER_RETRY_COOLDOWN_SECONDS",
	"DISPATCH_RADIUS_KM",
	"DISPATCH_RADIUS_MAX_KM",
	"RIDER_OFFLINE_SECONDS",
	"ASSIGNMENT_LEASE_SECONDS",
	"ASSIGNMENT_DB_LEASE_FALLBACK_SECONDS",
	"PAYMENT_TIMEOUT_MINUTES",
	"ETA_SPEED_KMPH",
	"WEBHOOK_TOLERANCE_SECONDS",
	"SWEEP_INTERVAL_MS",
	"XAUTOCLAIM_MIN_IDLE_MS",
	"SSE_KEEPALIVE_SECONDS",
}

func clearEnv(t *testing.T) {
	t.Helper()
	for _, name := range allEnvVars {
		t.Setenv(name, "")
	}
}

func setRequired(t *testing.T) {
	t.Helper()
	t.Setenv("DATABASE_URL", "postgres://tomato:tomato@localhost:5432/tomato")
	t.Setenv("JWT_SECRET", "test-jwt-secret")
}

func TestLoad_Defaults(t *testing.T) {
	clearEnv(t)
	setRequired(t)

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}

	if cfg.DatabaseURL != "postgres://tomato:tomato@localhost:5432/tomato" {
		t.Errorf("DatabaseURL = %q", cfg.DatabaseURL)
	}
	if cfg.JWTSecret != "test-jwt-secret" {
		t.Errorf("JWTSecret = %q", cfg.JWTSecret)
	}
	if cfg.TestDatabaseURL != "" {
		t.Errorf("TestDatabaseURL = %q, want empty", cfg.TestDatabaseURL)
	}
	if cfg.TestRedisAddr != "" {
		t.Errorf("TestRedisAddr = %q, want empty", cfg.TestRedisAddr)
	}
	if cfg.RedisAddr != "localhost:6379" {
		t.Errorf("RedisAddr = %q, want localhost:6379", cfg.RedisAddr)
	}
	if cfg.HTTPAddr != ":8080" {
		t.Errorf("HTTPAddr = %q, want :8080", cfg.HTTPAddr)
	}
	if cfg.WebhookSecret != "whsec_aiopen_r2_test" {
		t.Errorf("WebhookSecret = %q, want whsec_aiopen_r2_test", cfg.WebhookSecret)
	}
	if cfg.EvalEnabled != false {
		t.Errorf("EvalEnabled = %v, want false", cfg.EvalEnabled)
	}
	if cfg.WorkerCount != 4 {
		t.Errorf("WorkerCount = %d, want 4", cfg.WorkerCount)
	}
	if cfg.OfferTTL != 30*time.Second {
		t.Errorf("OfferTTL = %v, want 30s", cfg.OfferTTL)
	}
	if cfg.OfferRetryCooldown != 90*time.Second {
		t.Errorf("OfferRetryCooldown = %v, want 90s", cfg.OfferRetryCooldown)
	}
	if cfg.DispatchRadiusKm != 5 {
		t.Errorf("DispatchRadiusKm = %v, want 5", cfg.DispatchRadiusKm)
	}
	if cfg.DispatchRadiusMaxKm != 10 {
		t.Errorf("DispatchRadiusMaxKm = %v, want 10", cfg.DispatchRadiusMaxKm)
	}
	if cfg.RiderOffline != 60*time.Second {
		t.Errorf("RiderOffline = %v, want 60s", cfg.RiderOffline)
	}
	if cfg.AssignmentLease != 240*time.Second {
		t.Errorf("AssignmentLease = %v, want 240s", cfg.AssignmentLease)
	}
	if cfg.AssignmentDBLeaseFallback != 900*time.Second {
		t.Errorf("AssignmentDBLeaseFallback = %v, want 900s", cfg.AssignmentDBLeaseFallback)
	}
	if cfg.PaymentTimeout != 15*time.Minute {
		t.Errorf("PaymentTimeout = %v, want 15m", cfg.PaymentTimeout)
	}
	if cfg.ETASpeedKmph != 20 {
		t.Errorf("ETASpeedKmph = %v, want 20", cfg.ETASpeedKmph)
	}
	if cfg.WebhookTolerance != 300*time.Second {
		t.Errorf("WebhookTolerance = %v, want 300s", cfg.WebhookTolerance)
	}
	if cfg.SweepInterval != time.Second {
		t.Errorf("SweepInterval = %v, want 1s", cfg.SweepInterval)
	}
	if cfg.XAutoclaimMinIdle != 60*time.Second {
		t.Errorf("XAutoclaimMinIdle = %v, want 60s", cfg.XAutoclaimMinIdle)
	}
	if cfg.SSEKeepalive != 15*time.Second {
		t.Errorf("SSEKeepalive = %v, want 15s", cfg.SSEKeepalive)
	}
}

func TestLoad_Overrides(t *testing.T) {
	clearEnv(t)
	t.Setenv("DATABASE_URL", "postgres://app:app@db:5432/app")
	t.Setenv("JWT_SECRET", "jwt-override")
	t.Setenv("TOMATO_TEST_DATABASE_URL", "postgres://test:test@localhost:5433/test")
	t.Setenv("TOMATO_TEST_REDIS_ADDR", "localhost:6380")
	t.Setenv("REDIS_ADDR", "redis:6379")
	t.Setenv("HTTP_ADDR", ":9090")
	t.Setenv("WEBHOOK_SECRET", "whsec_override")
	t.Setenv("EVAL_ENABLED", "true")
	t.Setenv("WORKER_COUNT", "8")
	t.Setenv("OFFER_TTL_SECONDS", "45")
	t.Setenv("OFFER_RETRY_COOLDOWN_SECONDS", "0")
	t.Setenv("DISPATCH_RADIUS_KM", "2.5")
	t.Setenv("DISPATCH_RADIUS_MAX_KM", "7.5")
	t.Setenv("RIDER_OFFLINE_SECONDS", "10")
	t.Setenv("ASSIGNMENT_LEASE_SECONDS", "20")
	t.Setenv("ASSIGNMENT_DB_LEASE_FALLBACK_SECONDS", "30")
	t.Setenv("PAYMENT_TIMEOUT_MINUTES", "2")
	t.Setenv("ETA_SPEED_KMPH", "12.5")
	t.Setenv("WEBHOOK_TOLERANCE_SECONDS", "0")
	t.Setenv("SWEEP_INTERVAL_MS", "250")
	t.Setenv("XAUTOCLAIM_MIN_IDLE_MS", "5000")
	t.Setenv("SSE_KEEPALIVE_SECONDS", "5")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}

	if cfg.DatabaseURL != "postgres://app:app@db:5432/app" {
		t.Errorf("DatabaseURL = %q", cfg.DatabaseURL)
	}
	if cfg.JWTSecret != "jwt-override" {
		t.Errorf("JWTSecret = %q", cfg.JWTSecret)
	}
	if cfg.TestDatabaseURL != "postgres://test:test@localhost:5433/test" {
		t.Errorf("TestDatabaseURL = %q", cfg.TestDatabaseURL)
	}
	if cfg.TestRedisAddr != "localhost:6380" {
		t.Errorf("TestRedisAddr = %q", cfg.TestRedisAddr)
	}
	if cfg.RedisAddr != "redis:6379" {
		t.Errorf("RedisAddr = %q", cfg.RedisAddr)
	}
	if cfg.HTTPAddr != ":9090" {
		t.Errorf("HTTPAddr = %q", cfg.HTTPAddr)
	}
	if cfg.WebhookSecret != "whsec_override" {
		t.Errorf("WebhookSecret = %q", cfg.WebhookSecret)
	}
	if !cfg.EvalEnabled {
		t.Errorf("EvalEnabled = false, want true")
	}
	if cfg.WorkerCount != 8 {
		t.Errorf("WorkerCount = %d, want 8", cfg.WorkerCount)
	}
	if cfg.OfferTTL != 45*time.Second {
		t.Errorf("OfferTTL = %v, want 45s", cfg.OfferTTL)
	}
	if cfg.OfferRetryCooldown != 0 {
		t.Errorf("OfferRetryCooldown = %v, want 0", cfg.OfferRetryCooldown)
	}
	if cfg.DispatchRadiusKm != 2.5 {
		t.Errorf("DispatchRadiusKm = %v, want 2.5", cfg.DispatchRadiusKm)
	}
	if cfg.DispatchRadiusMaxKm != 7.5 {
		t.Errorf("DispatchRadiusMaxKm = %v, want 7.5", cfg.DispatchRadiusMaxKm)
	}
	if cfg.RiderOffline != 10*time.Second {
		t.Errorf("RiderOffline = %v, want 10s", cfg.RiderOffline)
	}
	if cfg.AssignmentLease != 20*time.Second {
		t.Errorf("AssignmentLease = %v, want 20s", cfg.AssignmentLease)
	}
	if cfg.AssignmentDBLeaseFallback != 30*time.Second {
		t.Errorf("AssignmentDBLeaseFallback = %v, want 30s", cfg.AssignmentDBLeaseFallback)
	}
	if cfg.PaymentTimeout != 2*time.Minute {
		t.Errorf("PaymentTimeout = %v, want 2m", cfg.PaymentTimeout)
	}
	if cfg.ETASpeedKmph != 12.5 {
		t.Errorf("ETASpeedKmph = %v, want 12.5", cfg.ETASpeedKmph)
	}
	if cfg.WebhookTolerance != 0 {
		t.Errorf("WebhookTolerance = %v, want 0", cfg.WebhookTolerance)
	}
	if cfg.SweepInterval != 250*time.Millisecond {
		t.Errorf("SweepInterval = %v, want 250ms", cfg.SweepInterval)
	}
	if cfg.XAutoclaimMinIdle != 5*time.Second {
		t.Errorf("XAutoclaimMinIdle = %v, want 5s", cfg.XAutoclaimMinIdle)
	}
	if cfg.SSEKeepalive != 5*time.Second {
		t.Errorf("SSEKeepalive = %v, want 5s", cfg.SSEKeepalive)
	}
}

func TestLoad_MissingRequired(t *testing.T) {
	cases := []struct {
		name string
		env  string
		want string
	}{
		{name: "database url", env: "DATABASE_URL", want: "DATABASE_URL"},
		{name: "jwt secret", env: "JWT_SECRET", want: "JWT_SECRET"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			clearEnv(t)
			setRequired(t)
			t.Setenv(tc.env, "")

			_, err := Load()
			if err == nil {
				t.Fatalf("Load() error = nil, want error mentioning %s", tc.want)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Errorf("Load() error = %q, want it to mention %s", err, tc.want)
			}
		})
	}
}

func TestLoad_MalformedValues(t *testing.T) {
	cases := []struct {
		name string
		env  string
		val  string
	}{
		{name: "eval enabled", env: "EVAL_ENABLED", val: "maybe"},
		{name: "worker count", env: "WORKER_COUNT", val: "four"},
		{name: "offer ttl", env: "OFFER_TTL_SECONDS", val: "1.5"},
		{name: "offer retry cooldown", env: "OFFER_RETRY_COOLDOWN_SECONDS", val: "soon"},
		{name: "dispatch radius", env: "DISPATCH_RADIUS_KM", val: "near"},
		{name: "dispatch radius nan", env: "DISPATCH_RADIUS_KM", val: "NaN"},
		{name: "dispatch radius max", env: "DISPATCH_RADIUS_MAX_KM", val: "far"},
		{name: "rider offline", env: "RIDER_OFFLINE_SECONDS", val: "60s"},
		{name: "assignment lease", env: "ASSIGNMENT_LEASE_SECONDS", val: "long"},
		{name: "assignment db lease fallback", env: "ASSIGNMENT_DB_LEASE_FALLBACK_SECONDS", val: "forever"},
		{name: "payment timeout", env: "PAYMENT_TIMEOUT_MINUTES", val: "fifteen"},
		{name: "eta speed", env: "ETA_SPEED_KMPH", val: "fast"},
		{name: "webhook tolerance", env: "WEBHOOK_TOLERANCE_SECONDS", val: "300s"},
		{name: "sweep interval", env: "SWEEP_INTERVAL_MS", val: "1s"},
		{name: "xautoclaim min idle", env: "XAUTOCLAIM_MIN_IDLE_MS", val: "never"},
		{name: "sse keepalive", env: "SSE_KEEPALIVE_SECONDS", val: "15s"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			clearEnv(t)
			setRequired(t)
			t.Setenv(tc.env, tc.val)

			_, err := Load()
			if err == nil {
				t.Fatalf("Load() error = nil, want error mentioning %s", tc.env)
			}
			if !strings.Contains(err.Error(), tc.env) {
				t.Errorf("Load() error = %q, want it to mention %s", err, tc.env)
			}
		})
	}
}

func TestLoad_InvalidValues(t *testing.T) {
	cases := []struct {
		name string
		env  string
		val  string
	}{
		{name: "zero worker count", env: "WORKER_COUNT", val: "0"},
		{name: "negative worker count", env: "WORKER_COUNT", val: "-1"},
		{name: "zero offer ttl", env: "OFFER_TTL_SECONDS", val: "0"},
		{name: "negative offer retry cooldown", env: "OFFER_RETRY_COOLDOWN_SECONDS", val: "-1"},
		{name: "zero dispatch radius", env: "DISPATCH_RADIUS_KM", val: "0"},
		{name: "zero dispatch radius max", env: "DISPATCH_RADIUS_MAX_KM", val: "0"},
		{name: "max radius smaller than radius", env: "DISPATCH_RADIUS_MAX_KM", val: "4"},
		{name: "zero rider offline", env: "RIDER_OFFLINE_SECONDS", val: "0"},
		{name: "zero assignment lease", env: "ASSIGNMENT_LEASE_SECONDS", val: "0"},
		{name: "zero assignment db lease fallback", env: "ASSIGNMENT_DB_LEASE_FALLBACK_SECONDS", val: "0"},
		{name: "zero payment timeout", env: "PAYMENT_TIMEOUT_MINUTES", val: "0"},
		{name: "zero eta speed", env: "ETA_SPEED_KMPH", val: "0"},
		{name: "negative webhook tolerance", env: "WEBHOOK_TOLERANCE_SECONDS", val: "-1"},
		{name: "zero sweep interval", env: "SWEEP_INTERVAL_MS", val: "0"},
		{name: "zero xautoclaim min idle", env: "XAUTOCLAIM_MIN_IDLE_MS", val: "0"},
		{name: "zero sse keepalive", env: "SSE_KEEPALIVE_SECONDS", val: "0"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			clearEnv(t)
			setRequired(t)
			t.Setenv(tc.env, tc.val)

			_, err := Load()
			if err == nil {
				t.Fatalf("Load() error = nil, want error mentioning %s", tc.env)
			}
			if !strings.Contains(err.Error(), tc.env) {
				t.Errorf("Load() error = %q, want it to mention %s", err, tc.env)
			}
		})
	}
}
