// Command tomato-sim is the G2 load and invariant simulator for Tomato.
// It drives 200 orders and 100 random-walking riders strictly through the
// public HTTP API with signed payment webhooks, then verifies all PLAN §5
// invariants and per-run completeness in Postgres inside a read-only
// repeatable-read snapshot.
package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/jainprakhar845/tomato/internal/config"
	"github.com/jainprakhar845/tomato/internal/platform/postgres"
)

const (
	defaultBaseURL          = "http://localhost:8080"
	defaultOrders           = 200
	defaultRiders           = 100
	defaultRestaurants      = 10
	defaultCustomers        = 50
	defaultRiderCapacity    = 2
	defaultCenterLat        = 12.9716
	defaultCenterLng        = 77.5946
	defaultPingInterval     = 5 * time.Second
	defaultPollInterval     = 150 * time.Millisecond
	defaultOrderConcurrency = 20
	defaultPickupDelay      = 25 * time.Millisecond
	defaultDeliveryDelay    = 25 * time.Millisecond
	defaultStepMinMeters    = 100.0
	defaultStepMaxMeters    = 300.0
	defaultMaxWalkKm        = 6.0
	defaultTimeout          = 5 * time.Minute
)

type simConfig struct {
	baseURL          string
	databaseURL      string
	webhookSecret    string
	orders           int
	riders           int
	restaurants      int
	customers        int
	riderCapacity    int
	centerLat        float64
	centerLng        float64
	pingInterval     time.Duration
	pollInterval     time.Duration
	orderConcurrency int
	pickupDelay      time.Duration
	deliveryDelay    time.Duration
	stepMinMeters    float64
	stepMaxMeters    float64
	maxWalkKm        float64
	timeout          time.Duration
	seed             int64
}

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	return runWithContext(ctx, args, stdout, stderr)
}

func runWithContext(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	cfg, err := parseFlags(args, stderr)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		fmt.Fprintf(stderr, "tomato-sim: %v\n", err)
		return 2
	}

	simCtx, cancel := context.WithTimeout(ctx, cfg.timeout)
	defer cancel()

	client := newHTTPClient()
	if err := checkHealthz(simCtx, client, cfg.baseURL); err != nil {
		fmt.Fprintf(stderr, "tomato-sim: health check failed: %v\n", err)
		return 1
	}

	// Open and ping Postgres upfront so invalid DSNs fail fast. The pool is
	// never used during the simulation itself; only verifyInvariants queries
	// it afterward inside a repeatable-read READ ONLY transaction.
	pool, err := postgres.NewPool(simCtx, cfg.databaseURL)
	if err != nil {
		fmt.Fprintf(stderr, "tomato-sim: postgres: %v\n", err)
		return 1
	}
	defer pool.Close()

	runID, err := generateRunID()
	if err != nil {
		fmt.Fprintf(stderr, "tomato-sim: generate run id: %v\n", err)
		return 1
	}

	fmt.Fprintf(stdout, "tomato-sim: start run_id=%s base_url=%s orders=%d riders=%d restaurants=%d customers=%d capacity=%d seed=%d ping_interval=%s max_walk_km=%.2f\n",
		runID, cfg.baseURL, cfg.orders, cfg.riders, cfg.restaurants, cfg.customers, cfg.riderCapacity, cfg.seed, cfg.pingInterval, cfg.maxWalkKm)

	sim := newSimulator(cfg, runID, client)
	result, err := sim.Run(simCtx)
	if err != nil {
		fmt.Fprintf(stderr, "tomato-sim: simulation failed: %v\n", err)
		return 1
	}

	report, err := verifyInvariants(simCtx, pool, result)
	printReport(stdout, result, report)
	if err != nil {
		fmt.Fprintf(stderr, "tomato-sim: invariant verification failed: %v\n", err)
		return 1
	}
	fmt.Fprintln(stdout, "tomato-sim: PASS (all invariants satisfied)")
	return 0
}

func parseFlags(args []string, stderr io.Writer) (simConfig, error) {
	flags := flag.NewFlagSet("tomato-sim", flag.ContinueOnError)
	flags.SetOutput(stderr)

	envWebhook := os.Getenv("WEBHOOK_SECRET")
	if envWebhook == "" {
		envWebhook = config.DefaultWebhookSecret
	}

	var cfg simConfig
	flags.StringVar(&cfg.baseURL, "base-url", defaultBaseURL, "base URL of the running tomato API server")
	flags.StringVar(&cfg.databaseURL, "database-url", os.Getenv("DATABASE_URL"), "Postgres DSN used for read-only post-run invariant checks (defaults to DATABASE_URL)")
	flags.StringVar(&cfg.webhookSecret, "webhook-secret", envWebhook, "HMAC secret for signing payment webhooks (defaults to WEBHOOK_SECRET or brief default)")
	flags.IntVar(&cfg.orders, "orders", defaultOrders, "number of orders to drive end-to-end")
	flags.IntVar(&cfg.riders, "riders", defaultRiders, "number of moving riders to simulate")
	flags.IntVar(&cfg.restaurants, "restaurants", defaultRestaurants, "number of restaurants to seed via eval API")
	flags.IntVar(&cfg.customers, "customers", defaultCustomers, "number of customers to seed via eval API")
	flags.IntVar(&cfg.riderCapacity, "rider-capacity", defaultRiderCapacity, "capacity per seeded rider")
	flags.Float64Var(&cfg.centerLat, "lat", defaultCenterLat, "center latitude for seeded actors and random walk")
	flags.Float64Var(&cfg.centerLng, "lng", defaultCenterLng, "center longitude for seeded actors and random walk")
	flags.DurationVar(&cfg.pingInterval, "ping-interval", defaultPingInterval, "interval between rider location pings")
	flags.DurationVar(&cfg.pollInterval, "poll-interval", defaultPollInterval, "interval between rider offer polls")
	flags.IntVar(&cfg.orderConcurrency, "order-concurrency", defaultOrderConcurrency, "concurrent order pipelines")
	flags.DurationVar(&cfg.pickupDelay, "pickup-delay", defaultPickupDelay, "delay between accept and PICKED_UP")
	flags.DurationVar(&cfg.deliveryDelay, "delivery-delay", defaultDeliveryDelay, "delay between PICKED_UP and DELIVERED")
	flags.Float64Var(&cfg.stepMinMeters, "step-min-m", defaultStepMinMeters, "minimum random-walk step distance in meters")
	flags.Float64Var(&cfg.stepMaxMeters, "step-max-m", defaultStepMaxMeters, "maximum random-walk step distance in meters")
	flags.Float64Var(&cfg.maxWalkKm, "max-walk-km", defaultMaxWalkKm, "maximum random-walk radius from center in km")
	flags.DurationVar(&cfg.timeout, "timeout", defaultTimeout, "overall simulator timeout")
	flags.Int64Var(&cfg.seed, "seed", 0, "random seed (0 picks current Unix nanoseconds)")

	if err := flags.Parse(args); err != nil {
		return simConfig{}, err
	}
	if flags.NArg() > 0 {
		return simConfig{}, fmt.Errorf("unexpected positional arguments: %v", flags.Args())
	}

	cfg.baseURL = strings.TrimRight(strings.TrimSpace(cfg.baseURL), "/")
	if err := validateConfig(cfg); err != nil {
		return simConfig{}, err
	}
	if cfg.seed == 0 {
		cfg.seed = time.Now().UnixNano()
	}
	return cfg, nil
}

func validateConfig(cfg simConfig) error {
	u, err := url.Parse(cfg.baseURL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return fmt.Errorf("--base-url must be an http(s) URL, got %q", cfg.baseURL)
	}
	if strings.TrimSpace(cfg.databaseURL) == "" {
		return errors.New("--database-url (or DATABASE_URL env) is required")
	}
	if cfg.webhookSecret == "" {
		return errors.New("--webhook-secret must not be empty")
	}
	if cfg.orders <= 0 {
		return fmt.Errorf("--orders must be positive, got %d", cfg.orders)
	}
	if cfg.riders <= 0 {
		return fmt.Errorf("--riders must be positive, got %d", cfg.riders)
	}
	if cfg.restaurants <= 0 {
		return fmt.Errorf("--restaurants must be positive, got %d", cfg.restaurants)
	}
	if cfg.customers <= 0 {
		return fmt.Errorf("--customers must be positive, got %d", cfg.customers)
	}
	if cfg.riderCapacity <= 0 {
		return fmt.Errorf("--rider-capacity must be positive, got %d", cfg.riderCapacity)
	}
	if !isFinite(cfg.centerLat) || cfg.centerLat < -90 || cfg.centerLat > 90 {
		return fmt.Errorf("--lat must be in [-90, 90], got %v", cfg.centerLat)
	}
	if !isFinite(cfg.centerLng) || cfg.centerLng < -180 || cfg.centerLng > 180 {
		return fmt.Errorf("--lng must be in [-180, 180], got %v", cfg.centerLng)
	}
	if cfg.pingInterval <= 0 {
		return fmt.Errorf("--ping-interval must be positive, got %s", cfg.pingInterval)
	}
	if cfg.pollInterval <= 0 {
		return fmt.Errorf("--poll-interval must be positive, got %s", cfg.pollInterval)
	}
	if cfg.orderConcurrency <= 0 {
		return fmt.Errorf("--order-concurrency must be positive, got %d", cfg.orderConcurrency)
	}
	if cfg.pickupDelay < 0 {
		return fmt.Errorf("--pickup-delay must be non-negative, got %s", cfg.pickupDelay)
	}
	if cfg.deliveryDelay < 0 {
		return fmt.Errorf("--delivery-delay must be non-negative, got %s", cfg.deliveryDelay)
	}
	if !isFinite(cfg.stepMinMeters) || cfg.stepMinMeters < 0 {
		return fmt.Errorf("--step-min-m must be finite and non-negative, got %v", cfg.stepMinMeters)
	}
	if !isFinite(cfg.stepMaxMeters) || cfg.stepMaxMeters <= 0 || cfg.stepMaxMeters < cfg.stepMinMeters {
		return fmt.Errorf("--step-max-m must be positive and >= --step-min-m (%v), got %v", cfg.stepMinMeters, cfg.stepMaxMeters)
	}
	if !isFinite(cfg.maxWalkKm) || cfg.maxWalkKm <= 0 {
		return fmt.Errorf("--max-walk-km must be finite and positive, got %v", cfg.maxWalkKm)
	}
	if cfg.timeout <= 0 {
		return fmt.Errorf("--timeout must be positive, got %s", cfg.timeout)
	}
	return nil
}

func isFinite(v float64) bool {
	return !math.IsNaN(v) && !math.IsInf(v, 0)
}

func generateRunID() (string, error) {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}
