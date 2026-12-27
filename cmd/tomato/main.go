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
	"github.com/jainprakhar845/tomato/internal/support"
	"github.com/jainprakhar845/tomato/internal/tracking"
)

const (
	// startupTimeout bounds the normal startup: connecting to both dependencies
	// and applying pending migrations.
	startupTimeout = 60 * time.Second
	// shutdownTimeout bounds the graceful drain of in-flight HTTP requests.
	shutdownTimeout = 10 * time.Second
	// readHeaderTimeout bounds how long a client may take to send headers.
	readHeaderTimeout = 10 * time.Second

	roleAll    = "all"
	roleAPI    = "api"
	roleWorker = "worker"
)

type serveOptions struct {
	role    string
	workers int
}

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

// run executes args and returns the process exit code.
func run(args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("tomato", flag.ContinueOnError)
	flags.SetOutput(stderr)
	migrateOnly := flags.Bool("migrate", false, "apply database migrations and exit")
	role := flags.String("role", roleAll, "process role: all, api, or worker")
	workers := flags.Int("workers", 0, "dispatch consumer concurrency (0 uses WORKER_COUNT)")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if !isValidRole(*role) {
		fmt.Fprintf(stderr, "tomato: invalid --role %q (want all, api, or worker)\n", *role)
		return 2
	}
	if *workers < 0 {
		fmt.Fprintf(stderr, "tomato: --workers must be non-negative, got %d\n", *workers)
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
	if err := serveWithOptions(ctx, stdout, serveOptions{role: *role, workers: *workers}); err != nil {
		fmt.Fprintf(stderr, "tomato: %v\n", err)
		return 1
	}
	return 0
}

func isValidRole(role string) bool {
	return role == roleAll || role == roleAPI || role == roleWorker
}

// serve is the normal all-in-one startup path.
func serve(ctx context.Context, stdout io.Writer) error {
	return serveWithOptions(ctx, stdout, serveOptions{role: roleAll})
}

// serveWithOptions verifies Postgres and Redis, applies migrations, and runs
// the selected role (all, api, or worker) until ctx is cancelled.
func serveWithOptions(ctx context.Context, stdout io.Writer, opts serveOptions) error {
	if opts.role == "" {
		opts.role = roleAll
	}
	if !isValidRole(opts.role) {
		return fmt.Errorf("invalid role %q", opts.role)
	}
	if opts.workers < 0 {
		return fmt.Errorf("workers must be non-negative, got %d", opts.workers)
	}

	cfg, pool, client, err := startup(ctx)
	if err != nil {
		return err
	}
	defer client.Close()
	defer pool.Close()

	runAPI := opts.role == roleAll || opts.role == roleAPI
	runWorker := opts.role == roleAll || opts.role == roleWorker

	clk := clock.System{}
	enqueuer := redis.NewDispatchEnqueuer(client)
	riderLocations := redis.NewRiderLocationStore(client).WithPingTTL(cfg.RiderOffline)
	trackingStore := redis.NewTrackingStore(client)
	publisher := tracking.NewRedisPublisherWithStore(trackingStore)
	offerSvc := dispatch.NewOfferService(dispatch.NewOfferStore(pool)).
		WithOfferTTL(cfg.OfferTTL).
		WithDBLeaseFallback(cfg.AssignmentDBLeaseFallback).
		WithEnqueuer(enqueuer).
		WithPublisher(publisher).
		WithTracking(trackingStore).
		WithClock(clk)

	var (
		worker      *dispatch.Worker
		workerCount int
	)
	if runWorker {
		workerCount = cfg.WorkerCount
		if opts.workers > 0 {
			workerCount = opts.workers
		}
		worker = dispatch.NewWorker(
			redis.NewDispatchConsumer(client),
			dispatch.NewWorkerStore(pool),
			offerSvc,
		).
			WithWorkerCount(workerCount).
			WithRadii(cfg.DispatchRadiusKm, cfg.DispatchRadiusMaxKm).
			WithCooldown(cfg.OfferRetryCooldown).
			WithReclaimMinIdle(cfg.XAutoclaimMinIdle).
			WithReclaimInterval(30 * cfg.SweepInterval)

		ensureCtx, cancel := context.WithTimeout(ctx, startupTimeout)
		err := worker.EnsureGroup(ensureCtx)
		cancel()
		if err != nil {
			return fmt.Errorf("dispatch: ensure consumer group: %w", err)
		}
	}

	var (
		server       *http.Server
		listener     net.Listener
		serveErr     chan error
		hub          *tracking.Hub
		cancelBridge context.CancelFunc
		bridgeWG     sync.WaitGroup
	)
	if runAPI {
		authn := auth.NewService(cfg.JWTSecret, clk)
		router := httpapi.NewRouter(authn)
		orderStore := orders.NewStore(pool)
		orderSvc := orders.NewService(orderStore).
			WithPaymentTimeout(cfg.PaymentTimeout).
			WithClock(clk).
			WithPublisher(publisher).
			WithTracking(trackingStore)
		router.RegisterOrders(orderSvc, enqueuer)
		hub = tracking.NewHub(tracking.DefaultSubscriberBuffer)
		bridge := tracking.NewBridge(client, hub)
		var bridgeCtx context.Context
		bridgeCtx, cancelBridge = context.WithCancel(ctx)
		bridgeWG.Add(1)
		go func() {
			defer bridgeWG.Done()
			if err := bridge.Run(bridgeCtx); err != nil && bridgeCtx.Err() == nil {
				fmt.Fprintf(stdout, "tomato: tracking bridge stopped: %v\n", err)
			}
		}()
		readyTimer := time.NewTimer(startupTimeout)
		select {
		case <-bridge.Ready():
			readyTimer.Stop()
		case <-ctx.Done():
			readyTimer.Stop()
			cancelBridge()
			hub.Close()
			bridgeWG.Wait()
			return nil
		case <-readyTimer.C:
			cancelBridge()
			hub.Close()
			bridgeWG.Wait()
			return fmt.Errorf("tracking: timed out waiting for Redis PSUBSCRIBE confirmation")
		}
		router.RegisterTracking(httpapi.TrackingConfig{
			Orders:       orderSvc,
			Tracking:     trackingStore,
			Hub:          hub,
			Keepalive:    cfg.SSEKeepalive,
			ETASpeedKmph: cfg.ETASpeedKmph,
		})
		paymentSvc := payments.NewService(payments.NewStore(pool, orderStore), cfg.WebhookSecret).
			WithTolerance(cfg.WebhookTolerance).
			WithClock(clk).
			WithPublisher(publisher)
		router.RegisterPayments(paymentSvc)
		riderSvc := riders.NewService(riders.NewStore(pool), riderLocations).
			WithClock(clk).
			WithTracking(trackingStore).
			WithPublisher(publisher).
			WithETASpeed(cfg.ETASpeedKmph)
		router.RegisterRiders(riderSvc)
		router.RegisterOffers(offerSvc)
		supportSvc := support.NewService(
			support.NewStore(pool),
			support.NewRedisPositionReader(trackingStore),
		).
			WithRiderOffline(cfg.RiderOffline).
			WithClock(clk)
		router.RegisterSupport(supportSvc)
		if cfg.EvalEnabled {
			evalSvc := eval.NewService(eval.NewStore(pool), authn, riderLocations).WithClock(clk)
			router.RegisterEval(evalSvc)
		}

		server = &http.Server{
			Addr:              cfg.HTTPAddr,
			Handler:           router,
			ReadHeaderTimeout: readHeaderTimeout,
		}
		listener, err = net.Listen("tcp", cfg.HTTPAddr)
		if err != nil {
			cancelBridge()
			hub.Close()
			bridgeWG.Wait()
			return fmt.Errorf("http: listen %s: %w", cfg.HTTPAddr, err)
		}

		serveErr = make(chan error, 1)
		go func() {
			err := server.Serve(listener)
			if errors.Is(err, http.ErrServerClosed) {
				err = nil
			}
			serveErr <- err
		}()
		defer func() {
			cancelBridge()
			hub.Close()
			bridgeWG.Wait()
		}()
	}

	if runWorker {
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
		offlineSweeper := dispatch.NewOfflineSweeper(pool, riderLocations).
			WithInterval(5 * cfg.SweepInterval)
		sweepWG.Add(1)
		go func() {
			defer sweepWG.Done()
			offlineSweeper.Run(sweepCtx)
		}()
		offerExpirySweeper := dispatch.NewOfferExpirySweeper(pool, enqueuer).
			WithInterval(cfg.SweepInterval)
		sweepWG.Add(1)
		go func() {
			defer sweepWG.Done()
			offerExpirySweeper.Run(sweepCtx)
		}()
		// OUT-OF-BRIEF: A4 (lease expiry revocation and outbox notification).
		leaseSweeper := dispatch.NewLeaseSweeper(pool, trackingStore, enqueuer).
			WithInterval(5 * cfg.SweepInterval).
			WithLeaseTimeout(cfg.AssignmentLease).
			WithClock(clk).
			WithPublisher(publisher)
		sweepWG.Add(1)
		go func() {
			defer sweepWG.Done()
			leaseSweeper.Run(sweepCtx)
		}()
		// OUT-OF-BRIEF: A3 (unpaid expiry sweep); AMBIGUITY: A10.
		unpaidExpirySweeper := dispatch.NewUnpaidExpirySweeper(pool).
			WithInterval(10 * cfg.SweepInterval).
			WithPublisher(publisher)
		sweepWG.Add(1)
		go func() {
			defer sweepWG.Done()
			unpaidExpirySweeper.Run(sweepCtx)
		}()
		reconciler := dispatch.NewReconciler(pool, enqueuer).
			WithInterval(3 * cfg.SweepInterval)
		sweepWG.Add(1)
		go func() {
			defer sweepWG.Done()
			reconciler.Run(sweepCtx)
		}()
		channelRebuildSweeper := dispatch.NewChannelRebuildSweeper(pool, trackingStore).
			WithInterval(30 * cfg.SweepInterval)
		sweepWG.Add(1)
		go func() {
			defer sweepWG.Done()
			channelRebuildSweeper.Run(sweepCtx)
		}()
		sweepWG.Add(1)
		go func() {
			defer sweepWG.Done()
			worker.RunReclaimer(sweepCtx)
		}()
		sweepWG.Add(1)
		go func() {
			defer sweepWG.Done()
			worker.Run(sweepCtx)
		}()
		defer func() {
			cancelSweeps()
			sweepWG.Wait()
		}()
	}

	if runAPI {
		fmt.Fprintf(stdout, "tomato: ready (postgres and redis connected, migrations current, role=%s, listening on %s)\n", opts.role, listener.Addr())
	} else {
		fmt.Fprintf(stdout, "tomato: ready (postgres and redis connected, migrations current, role=%s, workers=%d)\n", opts.role, workerCount)
	}

	if !runAPI {
		<-ctx.Done()
		return nil
	}

	select {
	case err := <-serveErr:
		if err != nil {
			return fmt.Errorf("http: serve: %w", err)
		}
		return nil
	case <-ctx.Done():
		// Close active SSE subscriptions first so server.Shutdown drains
		// streaming connections promptly instead of waiting for shutdownTimeout.
		cancelBridge()
		hub.Close()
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
