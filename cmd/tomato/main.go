// Command tomato is the single deployable for the Tomato backend.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	goredis "github.com/redis/go-redis/v9"

	migrations "github.com/jainprakhar845/tomato/db/migrations"
	"github.com/jainprakhar845/tomato/internal/auth"
	"github.com/jainprakhar845/tomato/internal/config"
	"github.com/jainprakhar845/tomato/internal/dispatch"
	"github.com/jainprakhar845/tomato/internal/eval"
	"github.com/jainprakhar845/tomato/internal/httpapi"
	"github.com/jainprakhar845/tomato/internal/orders"
	"github.com/jainprakhar845/tomato/internal/payments"
	"github.com/jainprakhar845/tomato/internal/platform/clock"
	"github.com/jainprakhar845/tomato/internal/platform/postgres"
	"github.com/jainprakhar845/tomato/internal/platform/redis"
	"github.com/jainprakhar845/tomato/internal/riders"
)

const (
	// startupTimeout bounds the normal startup: connecting to both dependencies
	// and applying pending migrations.
	startupTimeout = 60 * time.Second
	// shutdownTimeout bounds the graceful drain of in-flight HTTP requests.
	shutdownTimeout = 10 * time.Second
	// readHeaderTimeout bounds how long a client may take to send headers.
	readHeaderTimeout = 10 * time.Second
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

// run executes args and returns the process exit code.
func run(args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("tomato", flag.ContinueOnError)
	flags.SetOutput(stderr)
	migrateOnly := flags.Bool("migrate", false, "apply database migrations and exit")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}

	if *migrateOnly {
		if err := migrate(context.Background()); err != nil {
			fmt.Fprintf(stderr, "migrate: %v\n", err)
			return 1
		}
		fmt.Fprintln(stdout, "migrate: ok")
		return 0
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := serve(ctx, stdout); err != nil {
		fmt.Fprintf(stderr, "tomato: %v\n", err)
		return 1
	}
	return 0
}

// serve is the normal startup path. It refuses to start when a dependency is
// unreachable or a migration fails, so the process never runs without
// Postgres and Redis. Once ready it serves the HTTP API until ctx is
// cancelled, then shuts the server down gracefully.
func serve(ctx context.Context, stdout io.Writer) error {
	cfg, pool, client, err := startup(ctx)
	if err != nil {
		return err
	}
	defer client.Close()
	defer pool.Close()

	clk := clock.System{}
	authn := auth.NewService(cfg.JWTSecret, clk)
	router := httpapi.NewRouter(authn)
	orderStore := orders.NewStore(pool)
	orderSvc := orders.NewService(orderStore).
		WithPaymentTimeout(cfg.PaymentTimeout).
		WithClock(clk)
	router.RegisterOrders(orderSvc, redis.NewDispatchEnqueuer(client))
	paymentSvc := payments.NewService(payments.NewStore(pool, orderStore), cfg.WebhookSecret).
		WithTolerance(cfg.WebhookTolerance).
		WithClock(clk)
	router.RegisterPayments(paymentSvc)
	riderLocations := redis.NewRiderLocationStore(client).WithPingTTL(cfg.RiderOffline)
	riderSvc := riders.NewService(riders.NewStore(pool), riderLocations).
		WithClock(clk)
	router.RegisterRiders(riderSvc)
	if cfg.EvalEnabled {
		evalSvc := eval.NewService(eval.NewStore(pool), authn, riderLocations).WithClock(clk)
		router.RegisterEval(evalSvc)
	}

	server := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           router,
		ReadHeaderTimeout: readHeaderTimeout,
	}
	listener, err := net.Listen("tcp", cfg.HTTPAddr)
	if err != nil {
		return fmt.Errorf("http: listen %s: %w", cfg.HTTPAddr, err)
	}

	serveErr := make(chan error, 1)
	go func() {
		err := server.Serve(listener)
		if errors.Is(err, http.ErrServerClosed) {
			err = nil
		}
		serveErr <- err
	}()

	// OUT-OF-BRIEF: A1 (no-op outbox delivery sweep; see docs/ambiguous-not-focused.md).
	sweepCtx, cancelSweeps := context.WithCancel(ctx)
	var sweepWG sync.WaitGroup
	outboxSweeper := dispatch.NewOutboxSweeper(pool, dispatch.NoopSender{}).
		WithInterval(5 * cfg.SweepInterval)
	sweepWG.Add(1)
	go func() {
		defer sweepWG.Done()
		outboxSweeper.Run(sweepCtx)
	}()
	defer func() {
		cancelSweeps()
		sweepWG.Wait()
	}()

	// The dispatch worker (T13) starts here in a later task.
	fmt.Fprintf(stdout, "tomato: ready (postgres and redis connected, migrations current, listening on %s)\n", listener.Addr())

	select {
	case err := <-serveErr:
		if err != nil {
			return fmt.Errorf("http: serve: %w", err)
		}
		return nil
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
		defer cancel()
		if err := server.Shutdown(shutdownCtx); err != nil {
			_ = server.Close()
			return fmt.Errorf("http: shutdown: %w", err)
		}
		if err := <-serveErr; err != nil {
			return fmt.Errorf("http: serve: %w", err)
		}
		return nil
	}
}

// startup does everything that must happen before the API and worker roles
// begin: load the configuration, verify Postgres, verify Redis, and apply
// pending migrations. Both dependencies are checked before the database is
// changed. On success it returns the configuration and the open pool and
// client, which the caller must close; on failure it closes whatever it
// opened.
func startup(ctx context.Context) (config.Config, *pgxpool.Pool, *goredis.Client, error) {
	cfg, err := config.Load()
	if err != nil {
		return config.Config{}, nil, nil, fmt.Errorf("config: %w", err)
	}

	ctx, cancel := context.WithTimeout(ctx, startupTimeout)
	defer cancel()

	pool, err := postgres.NewPool(ctx, cfg.DatabaseURL)
	if err != nil {
		return config.Config{}, nil, nil, err
	}
	client, err := redis.Open(ctx, cfg.RedisAddr)
	if err != nil {
		pool.Close()
		return config.Config{}, nil, nil, err
	}
	if err := postgres.Migrate(ctx, pool, migrations.FS); err != nil {
		client.Close()
		pool.Close()
		return config.Config{}, nil, nil, err
	}
	return cfg, pool, client, nil
}

// migrate applies pending migrations to DATABASE_URL. Unlike the normal
// startup it needs no other configuration, so it can run on its own in a
// deployment step.
func migrate(ctx context.Context) error {
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		return fmt.Errorf("DATABASE_URL is required")
	}
	ctx, cancel := context.WithTimeout(ctx, startupTimeout)
	defer cancel()

	pool, err := postgres.NewPool(ctx, dsn)
	if err != nil {
		return err
	}
	defer pool.Close()

	return postgres.Migrate(ctx, pool, migrations.FS)
}
