// Package config loads runtime configuration from environment variables.
package config

import (
	"fmt"
	"math"
	"os"
	"strconv"
	"time"
)

// Config holds all runtime configuration defined in PLAN §14.
type Config struct {
	DatabaseURL               string
	TestDatabaseURL           string
	TestRedisAddr             string
	RedisAddr                 string
	HTTPAddr                  string
	JWTSecret                 string
	WebhookSecret             string
	EvalEnabled               bool
	WorkerCount               int
	OfferTTL                  time.Duration
	OfferRetryCooldown        time.Duration
	DispatchRadiusKm          float64
	DispatchRadiusMaxKm       float64
	RiderOffline              time.Duration
	AssignmentLease           time.Duration
	AssignmentDBLeaseFallback time.Duration
	PaymentTimeout            time.Duration
	ETASpeedKmph              float64
	WebhookTolerance          time.Duration
	SweepInterval             time.Duration
	XAutoclaimMinIdle         time.Duration
	SSEKeepalive              time.Duration
}

const (
	DefaultRedisAddr           = "localhost:6379"
	DefaultHTTPAddr            = ":8080"
	DefaultWebhookSecret       = "whsec_aiopen_r2_test"
	DefaultEvalEnabled         = false
	DefaultWorkerCount         = 4
	DefaultOfferTTLSeconds     = 30
	DefaultOfferRetryCooldown  = 90
	DefaultDispatchRadiusKm    = 5
	DefaultDispatchRadiusMaxKm = 10
	DefaultRiderOfflineSeconds = 60
	DefaultAssignmentLease     = 240
	DefaultAssignmentDBLease   = 900
	DefaultPaymentTimeoutMin   = 15
	DefaultETASpeedKmph        = 20
	DefaultWebhookTolerance    = 300
	DefaultSweepIntervalMs     = 1000
	DefaultXAutoclaimMinIdleMs = 60000
	DefaultSSEKeepaliveSeconds = 15
)

// Load reads configuration from the environment and validates it.
func Load() (Config, error) {
	var cfg Config
	var err error

	if cfg.DatabaseURL, err = requiredString("DATABASE_URL"); err != nil {
		return Config{}, err
	}
	if cfg.JWTSecret, err = requiredString("JWT_SECRET"); err != nil {
		return Config{}, err
	}

	cfg.TestDatabaseURL = optionalString("TOMATO_TEST_DATABASE_URL", "")
	cfg.TestRedisAddr = optionalString("TOMATO_TEST_REDIS_ADDR", "")
	cfg.RedisAddr = optionalString("REDIS_ADDR", DefaultRedisAddr)
	cfg.HTTPAddr = optionalString("HTTP_ADDR", DefaultHTTPAddr)
	cfg.WebhookSecret = optionalString("WEBHOOK_SECRET", DefaultWebhookSecret)

	if cfg.EvalEnabled, err = boolEnv("EVAL_ENABLED", DefaultEvalEnabled); err != nil {
		return Config{}, err
	}
	if cfg.WorkerCount, err = intEnv("WORKER_COUNT", DefaultWorkerCount); err != nil {
		return Config{}, err
	}
	if cfg.WorkerCount <= 0 {
		return Config{}, fmt.Errorf("WORKER_COUNT must be positive, got %d", cfg.WorkerCount)
	}

	if cfg.OfferTTL, err = positiveSeconds("OFFER_TTL_SECONDS", DefaultOfferTTLSeconds); err != nil {
		return Config{}, err
	}
	if cfg.OfferRetryCooldown, err = nonNegativeSeconds("OFFER_RETRY_COOLDOWN_SECONDS", DefaultOfferRetryCooldown); err != nil {
		return Config{}, err
	}
	if cfg.DispatchRadiusKm, err = floatEnv("DISPATCH_RADIUS_KM", DefaultDispatchRadiusKm); err != nil {
		return Config{}, err
	}
	if cfg.DispatchRadiusKm <= 0 {
		return Config{}, fmt.Errorf("DISPATCH_RADIUS_KM must be positive, got %v", cfg.DispatchRadiusKm)
	}
	if cfg.DispatchRadiusMaxKm, err = floatEnv("DISPATCH_RADIUS_MAX_KM", DefaultDispatchRadiusMaxKm); err != nil {
		return Config{}, err
	}
	if cfg.DispatchRadiusMaxKm <= 0 {
		return Config{}, fmt.Errorf("DISPATCH_RADIUS_MAX_KM must be positive, got %v", cfg.DispatchRadiusMaxKm)
	}
	if cfg.DispatchRadiusMaxKm < cfg.DispatchRadiusKm {
		return Config{}, fmt.Errorf("DISPATCH_RADIUS_MAX_KM (%v) must be at least DISPATCH_RADIUS_KM (%v)", cfg.DispatchRadiusMaxKm, cfg.DispatchRadiusKm)
	}
	if cfg.RiderOffline, err = positiveSeconds("RIDER_OFFLINE_SECONDS", DefaultRiderOfflineSeconds); err != nil {
		return Config{}, err
	}
	if cfg.AssignmentLease, err = positiveSeconds("ASSIGNMENT_LEASE_SECONDS", DefaultAssignmentLease); err != nil {
		return Config{}, err
	}
	if cfg.AssignmentDBLeaseFallback, err = positiveSeconds("ASSIGNMENT_DB_LEASE_FALLBACK_SECONDS", DefaultAssignmentDBLease); err != nil {
		return Config{}, err
	}
	if cfg.PaymentTimeout, err = positiveMinutes("PAYMENT_TIMEOUT_MINUTES", DefaultPaymentTimeoutMin); err != nil {
		return Config{}, err
	}
	if cfg.ETASpeedKmph, err = floatEnv("ETA_SPEED_KMPH", DefaultETASpeedKmph); err != nil {
		return Config{}, err
	}
	if cfg.ETASpeedKmph <= 0 {
		return Config{}, fmt.Errorf("ETA_SPEED_KMPH must be positive, got %v", cfg.ETASpeedKmph)
	}
	if cfg.WebhookTolerance, err = nonNegativeSeconds("WEBHOOK_TOLERANCE_SECONDS", DefaultWebhookTolerance); err != nil {
		return Config{}, err
	}
	if cfg.SweepInterval, err = positiveMillis("SWEEP_INTERVAL_MS", DefaultSweepIntervalMs); err != nil {
		return Config{}, err
	}
	if cfg.XAutoclaimMinIdle, err = positiveMillis("XAUTOCLAIM_MIN_IDLE_MS", DefaultXAutoclaimMinIdleMs); err != nil {
		return Config{}, err
	}
	if cfg.SSEKeepalive, err = positiveSeconds("SSE_KEEPALIVE_SECONDS", DefaultSSEKeepaliveSeconds); err != nil {
		return Config{}, err
	}

	return cfg, nil
}

func requiredString(name string) (string, error) {
	v := os.Getenv(name)
	if v == "" {
		return "", fmt.Errorf("%s is required", name)
	}
	return v, nil
}

func optionalString(name, def string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return def
}

func boolEnv(name string, def bool) (bool, error) {
	v := os.Getenv(name)
	if v == "" {
		return def, nil
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		return false, fmt.Errorf("%s must be a boolean: %w", name, err)
	}
	return b, nil
}

func intEnv(name string, def int) (int, error) {
	v := os.Getenv(name)
	if v == "" {
		return def, nil
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return 0, fmt.Errorf("%s must be an integer: %w", name, err)
	}
	return n, nil
}

func floatEnv(name string, def float64) (float64, error) {
	v := os.Getenv(name)
	if v == "" {
		return def, nil
	}
	f, err := strconv.ParseFloat(v, 64)
	if err != nil {
		return 0, fmt.Errorf("%s must be a number: %w", name, err)
	}
	if math.IsNaN(f) || math.IsInf(f, 0) {
		return 0, fmt.Errorf("%s must be a finite number: %v", name, f)
	}
	return f, nil
}

func positiveSeconds(name string, def int) (time.Duration, error) {
	v := os.Getenv(name)
	if v == "" {
		return time.Duration(def) * time.Second, nil
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return 0, fmt.Errorf("%s must be an integer: %w", name, err)
	}
	if n <= 0 {
		return 0, fmt.Errorf("%s must be positive, got %d", name, n)
	}
	return time.Duration(n) * time.Second, nil
}

func nonNegativeSeconds(name string, def int) (time.Duration, error) {
	v := os.Getenv(name)
	if v == "" {
		return time.Duration(def) * time.Second, nil
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return 0, fmt.Errorf("%s must be an integer: %w", name, err)
	}
	if n < 0 {
		return 0, fmt.Errorf("%s must not be negative, got %d", name, n)
	}
	return time.Duration(n) * time.Second, nil
}

func positiveMinutes(name string, def int) (time.Duration, error) {
	v := os.Getenv(name)
	if v == "" {
		return time.Duration(def) * time.Minute, nil
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return 0, fmt.Errorf("%s must be an integer: %w", name, err)
	}
	if n <= 0 {
		return 0, fmt.Errorf("%s must be positive, got %d", name, n)
	}
	return time.Duration(n) * time.Minute, nil
}

func positiveMillis(name string, def int) (time.Duration, error) {
	v := os.Getenv(name)
	if v == "" {
		return time.Duration(def) * time.Millisecond, nil
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return 0, fmt.Errorf("%s must be an integer: %w", name, err)
	}
	if n <= 0 {
		return 0, fmt.Errorf("%s must be positive, got %d", name, n)
	}
	return time.Duration(n) * time.Millisecond, nil
}
