package dispatch

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	platformredis "github.com/jainprakhar845/tomato/internal/platform/redis"
	"github.com/jainprakhar845/tomato/internal/types"
)

const (
	// DefaultWorkerCount is the default number of concurrent dispatch consumers
	// (PLAN §14).
	DefaultWorkerCount = 4
	// DefaultDispatchRadiusKm is the initial candidate search radius (PLAN §14).
	DefaultDispatchRadiusKm = 5.0
	// DefaultDispatchRadiusMaxKm is the maximum candidate search radius (PLAN §14).
	DefaultDispatchRadiusMaxKm = 10.0
	// DefaultOfferRetryCooldown is the cooldown before re-offering an order to
	// a rider whose latest ended offer expired or whose latest ended assignment
	// was revoked (PLAN §8.5, §14).
	DefaultOfferRetryCooldown = 90 * time.Second
	// DefaultReadBlock bounds how long XREADGROUP blocks waiting for messages so
	// shutdown stays responsive.
	DefaultReadBlock = 1 * time.Second
	// DefaultErrorBackoff prevents hot spinning when Redis or Postgres fails.
	DefaultErrorBackoff = 200 * time.Millisecond
	// DefaultReclaimInterval is the PEL reclaim sweep interval from PLAN §8.7.
	DefaultReclaimInterval = 30 * time.Second
	// DefaultReclaimMinIdle is XAUTOCLAIM_MIN_IDLE_MS from PLAN §14.
	DefaultReclaimMinIdle = 60 * time.Second
	// DefaultReclaimBatchSize bounds how many pending messages one XAUTOCLAIM
	// call inspects.
	DefaultReclaimBatchSize = platformredis.DefaultReclaimBatchSize
)

// OrderDispatchSnapshot holds the unlocked Postgres read used to validate a
// dispatch job before searching Redis GEO.
type OrderDispatchSnapshot struct {
	OrderID            string
	CityID             string
	Status             string
	ActiveAssignmentID *string
	RestaurantLat      float64
	RestaurantLng      float64
	HasActiveOffer     bool
}

// WorkerStore owns the SQL queries used by the dispatch worker outside of
// OfferStore.CreateOffer.
type WorkerStore struct {
	pool *pgxpool.Pool
}

// NewWorkerStore returns a WorkerStore backed by pool.
func NewWorkerStore(pool *pgxpool.Pool) *WorkerStore {
	return &WorkerStore{pool: pool}
}

// LoadDispatchSnapshot reads the order's dispatch eligibility and restaurant
// coordinates without holding row locks across Redis calls (PLAN §8.3 step 2).
func (s *WorkerStore) LoadDispatchSnapshot(ctx context.Context, orderID string) (OrderDispatchSnapshot, error) {
	if s == nil || s.pool == nil {
		return OrderDispatchSnapshot{}, errors.New("dispatch: worker store pool is nil")
	}
	var snap OrderDispatchSnapshot
	if err := s.pool.QueryRow(ctx, `
SELECT
  o.id,
  o.city_id,
  o.status,
  o.active_assignment_id,
  r.lat,
  r.lng,
  EXISTS (SELECT 1 FROM offers f WHERE f.order_id = o.id AND f.status = 'OFFERED')
FROM orders o
JOIN restaurants r ON r.id = o.restaurant_id
WHERE o.id = $1`, orderID).Scan(
		&snap.OrderID,
		&snap.CityID,
		&snap.Status,
		&snap.ActiveAssignmentID,
		&snap.RestaurantLat,
		&snap.RestaurantLng,
		&snap.HasActiveOffer,
	); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return OrderDispatchSnapshot{}, fmt.Errorf("%w: %s", ErrOrderNotFound, orderID)
		}
		return OrderDispatchSnapshot{}, fmt.Errorf("dispatch: load snapshot for order %s: %w", orderID, err)
	}
	return snap, nil
}

// DeferOrder records exponential backoff in dispatch_state (5s, 10s, 20s, 30s
// cap) and increments attempt (PLAN §8.3 step 5). Upsert ensures direct-SQL
// orders without a pre-existing dispatch_state row still progress cleanly.
// Reconciler (reconciler.go) re-enqueues the order once next_attempt_at passes.
func (s *WorkerStore) DeferOrder(ctx context.Context, orderID string) error {
	if s == nil || s.pool == nil {
		return errors.New("dispatch: worker store pool is nil")
	}
	if _, err := s.pool.Exec(ctx, `
INSERT INTO dispatch_state (order_id, attempt, next_attempt_at)
VALUES ($1, 1, now() + make_interval(secs => 5))
ON CONFLICT (order_id) DO UPDATE
SET attempt = dispatch_state.attempt + 1,
    next_attempt_at = now() + (LEAST(30, 5 * POWER(2, LEAST(dispatch_state.attempt, 10)))::double precision * interval '1 second')`,
		orderID); err != nil {
		return fmt.Errorf("dispatch: defer order %s: %w", orderID, err)
	}
	return nil
}

// LoadCooldownRiders returns rider IDs currently in cooldown for orderID using
// exactly two queries: one for the order's offer history and one for its
// assignment history (PLAN §8.3, §8.5).
//
// A rider is skipped only when:
//   - their most recent ended offer for orderID is EXPIRED and ended less than
//     cooldown ago (a newer REVOKED(CAPACITY) or ACCEPTED offer clears offer
//     cooldown), or
//   - their most recent ended assignment for orderID is REVOKED and ended less
//     than cooldown ago (COMPLETED assignments never trigger cooldown).
func (s *WorkerStore) LoadCooldownRiders(ctx context.Context, orderID string, cooldown time.Duration) (map[string]struct{}, error) {
	if s == nil || s.pool == nil {
		return nil, errors.New("dispatch: worker store pool is nil")
	}
	if cooldown <= 0 {
		return nil, nil
	}

	secs := cooldown.Seconds()
	blocked := make(map[string]struct{})

	offerRows, err := s.pool.Query(ctx, `
SELECT rider_id
FROM (
  SELECT DISTINCT ON (rider_id) rider_id, status, ended_at
  FROM offers
  WHERE order_id = $1 AND ended_at IS NOT NULL
  ORDER BY rider_id, ended_at DESC, id DESC
) latest
WHERE status = 'EXPIRED'
  AND ended_at > now() - make_interval(secs => $2)`, orderID, secs)
	if err != nil {
		return nil, fmt.Errorf("dispatch: load offer cooldown riders for order %s: %w", orderID, err)
	}
	if err := scanNormalizedRiderIDs(offerRows, blocked); err != nil {
		return nil, fmt.Errorf("dispatch: scan offer cooldown riders for order %s: %w", orderID, err)
	}

	assignRows, err := s.pool.Query(ctx, `
SELECT rider_id
FROM (
  SELECT DISTINCT ON (rider_id) rider_id, status, ended_at
  FROM assignments
  WHERE order_id = $1 AND ended_at IS NOT NULL
  ORDER BY rider_id, ended_at DESC, id DESC
) latest
WHERE status = 'REVOKED'
  AND ended_at > now() - make_interval(secs => $2)`, orderID, secs)
	if err != nil {
		return nil, fmt.Errorf("dispatch: load assignment cooldown riders for order %s: %w", orderID, err)
	}
	if err := scanNormalizedRiderIDs(assignRows, blocked); err != nil {
		return nil, fmt.Errorf("dispatch: scan assignment cooldown riders for order %s: %w", orderID, err)
	}

	return blocked, nil
}

func scanNormalizedRiderIDs(rows pgx.Rows, out map[string]struct{}) error {
	defer rows.Close()
	for rows.Next() {
		var rawID string
		if err := rows.Scan(&rawID); err != nil {
			return err
		}
		if id := strings.ToLower(strings.TrimSpace(rawID)); id != "" {
			out[id] = struct{}{}
		}
	}
	return rows.Err()
}

type dispatchQueue interface {
	EnsureGroup(ctx context.Context, stream, group string) error
	ReadJobs(ctx context.Context, stream, group, consumer string, count int64, block time.Duration) ([]platformredis.DispatchJob, error)
	ReclaimJobs(ctx context.Context, stream, group, consumer, start string, minIdle time.Duration, count int64) ([]platformredis.DispatchJob, string, error)
	Ack(ctx context.Context, stream, group, msgID string) error
	SearchNearbyRiders(ctx context.Context, cityID string, lat, lng, radiusKm float64) ([]string, error)
	FilterFreshRiders(ctx context.Context, riderIDs []string) ([]string, error)
}

type dispatchSnapshotStore interface {
	LoadDispatchSnapshot(ctx context.Context, orderID string) (OrderDispatchSnapshot, error)
	LoadCooldownRiders(ctx context.Context, orderID string, cooldown time.Duration) (map[string]struct{}, error)
	DeferOrder(ctx context.Context, orderID string) error
}

type jobCooldownState struct {
	loaded bool
	riders map[string]struct{}
}

type offerCreator interface {
	CreateOffer(ctx context.Context, orderID, expectedCityID, riderID string) (types.Offer, error)
}

// Worker consumes dispatch jobs from Redis, validates orders in Postgres,
// searches nearby fresh riders (5 km then 10 km) skipping riders in cooldown,
// and attempts one small CreateOffer transaction per candidate (PLAN §8.3,
// §8.5, §8.7, T13, T18, T26).
type Worker struct {
	queue            dispatchQueue
	store            dispatchSnapshotStore
	offers           offerCreator
	stream           string
	group            string
	consumerPrefix   string
	workerCount      int
	radiusKm         float64
	maxRadiusKm      float64
	cooldown         time.Duration
	readBlock        time.Duration
	errorBackoff     time.Duration
	reclaimInterval  time.Duration
	reclaimMinIdle   time.Duration
	reclaimBatchSize int64
}

// NewWorker returns a Worker configured with default stream, group, radii,
// cooldown, reclaim settings, and concurrency from PLAN §14.
func NewWorker(queue dispatchQueue, store dispatchSnapshotStore, offers offerCreator) *Worker {
	host, err := os.Hostname()
	if err != nil || strings.TrimSpace(host) == "" {
		host = "tomato"
	}
	return &Worker{
		queue:            queue,
		store:            store,
		offers:           offers,
		stream:           platformredis.DispatchReadyStream,
		group:            platformredis.DispatchConsumerGroup,
		consumerPrefix:   fmt.Sprintf("%s-%d", host, os.Getpid()),
		workerCount:      DefaultWorkerCount,
		radiusKm:         DefaultDispatchRadiusKm,
		maxRadiusKm:      DefaultDispatchRadiusMaxKm,
		cooldown:         DefaultOfferRetryCooldown,
		readBlock:        DefaultReadBlock,
		errorBackoff:     DefaultErrorBackoff,
		reclaimInterval:  DefaultReclaimInterval,
		reclaimMinIdle:   DefaultReclaimMinIdle,
		reclaimBatchSize: DefaultReclaimBatchSize,
	}
}

// WithStream overrides the dispatch stream name (used by isolated tests).
func (w *Worker) WithStream(stream string) *Worker {
	if strings.TrimSpace(stream) != "" {
		w.stream = stream
	}
	return w
}

// WithGroup overrides the consumer group name (used by isolated tests).
func (w *Worker) WithGroup(group string) *Worker {
	if strings.TrimSpace(group) != "" {
		w.group = group
	}
	return w
}

// WithConsumerPrefix sets the prefix used to derive unique consumer names for
// each worker goroutine (<prefix>-<i>).
func (w *Worker) WithConsumerPrefix(prefix string) *Worker {
	if strings.TrimSpace(prefix) != "" {
		w.consumerPrefix = prefix
	}
	return w
}

// WithWorkerCount sets concurrent consumer goroutines. Non-positive values are
// ignored.
func (w *Worker) WithWorkerCount(n int) *Worker {
	if n > 0 {
		w.workerCount = n
	}
	return w
}

// WithRadii configures the first and maximum search radii in kilometres.
func (w *Worker) WithRadii(radiusKm, maxRadiusKm float64) *Worker {
	if radiusKm > 0 && maxRadiusKm >= radiusKm {
		w.radiusKm = radiusKm
		w.maxRadiusKm = maxRadiusKm
	}
	return w
}

// WithCooldown configures OFFER_RETRY_COOLDOWN_SECONDS. Zero disables cooldown
// filtering; negative values are ignored.
func (w *Worker) WithCooldown(d time.Duration) *Worker {
	if d >= 0 {
		w.cooldown = d
	}
	return w
}

// WithReadBlock configures the XREADGROUP block timeout. Non-positive values
// are ignored.
func (w *Worker) WithReadBlock(d time.Duration) *Worker {
	if d > 0 {
		w.readBlock = d
	}
	return w
}

// WithErrorBackoff configures the pause after transient read errors.
// Non-positive values are ignored.
func (w *Worker) WithErrorBackoff(d time.Duration) *Worker {
	if d > 0 {
		w.errorBackoff = d
	}
	return w
}

// WithReclaimInterval configures the PEL reclaim sweep interval (PLAN §8.7).
// Non-positive values are ignored.
func (w *Worker) WithReclaimInterval(d time.Duration) *Worker {
	if d > 0 {
		w.reclaimInterval = d
	}
	return w
}

// WithReclaimMinIdle configures XAUTOCLAIM_MIN_IDLE_MS (PLAN §14).
// Non-positive values are ignored.
func (w *Worker) WithReclaimMinIdle(d time.Duration) *Worker {
	if d > 0 {
		w.reclaimMinIdle = d
	}
	return w
}

// WithReclaimBatchSize configures how many pending messages each XAUTOCLAIM
// call inspects. Non-positive values are ignored.
func (w *Worker) WithReclaimBatchSize(n int64) *Worker {
	if n > 0 {
		w.reclaimBatchSize = n
	}
	return w
}

// ReclaimOnce scans the consumer group's PEL using XAUTOCLAIM for messages
// idle at least reclaimMinIdle and replays each reclaimed job through
// ProcessJob. Jobs that fail transiently remain pending for a future reclaim.
// Missing consumer groups are recreated. It returns how many jobs were
// reclaimed.
func (w *Worker) ReclaimOnce(ctx context.Context) (int, error) {
	if w == nil || w.queue == nil || w.store == nil || w.offers == nil {
		return 0, errors.New("dispatch: worker dependencies are not configured")
	}
	minIdle := w.reclaimMinIdle
	if minIdle <= 0 {
		minIdle = DefaultReclaimMinIdle
	}
	batchSize := w.reclaimBatchSize
	if batchSize <= 0 {
		batchSize = DefaultReclaimBatchSize
	}
	consumer := fmt.Sprintf("%s-reclaim", w.consumerPrefix)

	var (
		reclaimed int
		errs      []error
		cursor    = "0-0"
	)
	for {
		if ctx.Err() != nil {
			errs = append(errs, ctx.Err())
			break
		}
		jobs, next, err := w.queue.ReclaimJobs(ctx, w.stream, w.group, consumer, cursor, minIdle, batchSize)
		if err != nil {
			if errors.Is(err, platformredis.ErrNoGroup) {
				log.Printf("dispatch: reclaimer %s lost group %s/%s, recreating: %v", consumer, w.stream, w.group, err)
				if ensureErr := w.queue.EnsureGroup(ctx, w.stream, w.group); ensureErr != nil {
					errs = append(errs, ensureErr)
				}
				return reclaimed, errors.Join(errs...)
			}
			errs = append(errs, err)
			return reclaimed, errors.Join(errs...)
		}

		for _, job := range jobs {
			reclaimed++
			if err := w.ProcessJob(ctx, job); err != nil {
				errs = append(errs, fmt.Errorf("dispatch: replay reclaimed job %s (order %s): %w", job.MessageID, job.OrderID, err))
			}
		}

		if next == "" || next == "0-0" || next == cursor {
			break
		}
		cursor = next
	}
	return reclaimed, errors.Join(errs...)
}

// RunReclaimer executes ReclaimOnce on reclaimInterval until ctx is cancelled.
func (w *Worker) RunReclaimer(ctx context.Context) {
	if w == nil || w.queue == nil || w.store == nil || w.offers == nil {
		log.Printf("dispatch: worker reclaimer dependencies are not configured")
		return
	}
	interval := w.reclaimInterval
	if interval <= 0 {
		interval = DefaultReclaimInterval
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if _, err := w.ReclaimOnce(ctx); err != nil && ctx.Err() == nil {
				log.Printf("dispatch: PEL reclaim sweep: %v", err)
			}
		}
	}
}

// EnsureGroup ensures the consumer group exists on the configured stream.
func (w *Worker) EnsureGroup(ctx context.Context) error {
	if w == nil || w.queue == nil {
		return errors.New("dispatch: worker queue is nil")
	}
	return w.queue.EnsureGroup(ctx, w.stream, w.group)
}

// Run starts workerCount consumer goroutines with distinct consumer names and
// blocks until ctx is cancelled and all consumers exit.
func (w *Worker) Run(ctx context.Context) {
	if w == nil || w.queue == nil || w.store == nil || w.offers == nil {
		log.Printf("dispatch: worker dependencies are not configured")
		return
	}
	count := w.workerCount
	if count <= 0 {
		count = DefaultWorkerCount
	}
	var wg sync.WaitGroup
	for i := 0; i < count; i++ {
		consumer := fmt.Sprintf("%s-%d", w.consumerPrefix, i)
		wg.Add(1)
		go func(name string) {
			defer wg.Done()
			w.runConsumer(ctx, name)
		}(consumer)
	}
	wg.Wait()
}

func (w *Worker) runConsumer(ctx context.Context, consumer string) {
	for {
		if ctx.Err() != nil {
			return
		}
		jobs, err := w.queue.ReadJobs(ctx, w.stream, w.group, consumer, 1, w.readBlock)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			if errors.Is(err, platformredis.ErrNoGroup) {
				log.Printf("dispatch: consumer %s lost group %s/%s, recreating: %v", consumer, w.stream, w.group, err)
				if ensureErr := w.queue.EnsureGroup(ctx, w.stream, w.group); ensureErr != nil && ctx.Err() == nil {
					log.Printf("dispatch: consumer %s recreate group %s/%s: %v", consumer, w.stream, w.group, ensureErr)
					sleepWithContext(ctx, w.errorBackoff)
				}
				continue
			}
			log.Printf("dispatch: consumer %s read %s/%s: %v", consumer, w.stream, w.group, err)
			sleepWithContext(ctx, w.errorBackoff)
			continue
		}
		for _, job := range jobs {
			if err := w.ProcessJob(ctx, job); err != nil && ctx.Err() == nil {
				log.Printf("dispatch: consumer %s job %s (order %s) left pending: %v", consumer, job.MessageID, job.OrderID, err)
				sleepWithContext(ctx, w.errorBackoff)
			}
		}
	}
}

// ProcessJob handles one stream message. It XACKs only once the job is
// resolved (poison, stale/duplicate, offer created, or deferred with backoff).
// Transient Redis or Postgres errors return non-nil without XACK so the
// message stays pending for XAUTOCLAIM reclaim (ReclaimOnce).
func (w *Worker) ProcessJob(ctx context.Context, job platformredis.DispatchJob) error {
	if w == nil || w.queue == nil || w.store == nil || w.offers == nil {
		return errors.New("dispatch: worker dependencies are not configured")
	}

	// Validate UUID syntax before touching Postgres so historical or malformed
	// stream entries never trigger SQLSTATE 22P02 and sit forever in the PEL.
	orderID, err := normalizeUUID(job.OrderID, "order_id")
	if err != nil {
		log.Printf("dispatch: acking poison job %s: %v", job.MessageID, err)
		return w.queue.Ack(ctx, w.stream, w.group, job.MessageID)
	}
	jobCityID, err := normalizeUUID(job.CityID, "city_id")
	if err != nil {
		log.Printf("dispatch: acking poison job %s: %v", job.MessageID, err)
		return w.queue.Ack(ctx, w.stream, w.group, job.MessageID)
	}

	snap, err := w.store.LoadDispatchSnapshot(ctx, orderID)
	if err != nil {
		if errors.Is(err, ErrOrderNotFound) {
			return w.queue.Ack(ctx, w.stream, w.group, job.MessageID)
		}
		return err
	}
	snapCityID := strings.ToLower(strings.TrimSpace(snap.CityID))
	if snapCityID != jobCityID ||
		snap.Status != string(types.StatusReady) ||
		snap.ActiveAssignmentID != nil ||
		snap.HasActiveOffer {
		return w.queue.Ack(ctx, w.stream, w.group, job.MessageID)
	}

	// Try the initial radius first using the Postgres-verified city_id. One
	// cooldown snapshot is shared across both the 5 km and 10 km searches.
	tried := make(map[string]struct{})
	var cooldown jobCooldownState
	done, err := w.tryRadius(ctx, orderID, snapCityID, snap.RestaurantLat, snap.RestaurantLng, w.radiusKm, tried, &cooldown)
	if err != nil {
		return err
	}
	if done {
		return w.queue.Ack(ctx, w.stream, w.group, job.MessageID)
	}

	// AMBIGUITY: PLAN §3 requires searching within 10 km when no online,
	// under-capacity rider exists within 5 km, whereas §8.3 step 3 only refers
	// to an empty filtered candidate list. Fall through to maxRadiusKm while
	// skipping candidates already attempted in the inner radius (A15).
	if w.maxRadiusKm > w.radiusKm {
		done, err = w.tryRadius(ctx, orderID, snapCityID, snap.RestaurantLat, snap.RestaurantLng, w.maxRadiusKm, tried, &cooldown)
		if err != nil {
			return err
		}
		if done {
			return w.queue.Ack(ctx, w.stream, w.group, job.MessageID)
		}
	}

	// No available candidate within maxRadiusKm: record backoff and ACK.
	// The reconciler will re-enqueue once next_attempt_at passes.
	if err := w.store.DeferOrder(ctx, orderID); err != nil {
		return err
	}
	return w.queue.Ack(ctx, w.stream, w.group, job.MessageID)
}

// tryRadius searches one radius, removes riders in cooldown (using a single
// per-job snapshot loaded at most once across both radii) and stale riders,
// and tries CreateOffer per candidate in nearest-first order. It returns
// done=true when the job is resolved (offer created or job-stop error).
func (w *Worker) tryRadius(ctx context.Context, orderID, cityID string, lat, lng, radiusKm float64, tried map[string]struct{}, cooldown *jobCooldownState) (done bool, err error) {
	candidates, err := w.queue.SearchNearbyRiders(ctx, cityID, lat, lng, radiusKm)
	if err != nil {
		return false, err
	}
	untried := make([]string, 0, len(candidates))
	for _, rawID := range candidates {
		id := strings.ToLower(strings.TrimSpace(rawID))
		if id == "" {
			continue
		}
		if _, seen := tried[id]; seen {
			continue
		}
		untried = append(untried, id)
	}
	if len(untried) == 0 {
		return false, nil
	}

	if !cooldown.loaded {
		if w.cooldown > 0 {
			riders, err := w.store.LoadCooldownRiders(ctx, orderID, w.cooldown)
			if err != nil {
				return false, err
			}
			cooldown.riders = riders
		}
		cooldown.loaded = true
	}

	eligible := make([]string, 0, len(untried))
	for _, id := range untried {
		if _, blocked := cooldown.riders[id]; blocked {
			tried[id] = struct{}{}
			continue
		}
		eligible = append(eligible, id)
	}
	if len(eligible) == 0 {
		return false, nil
	}

	fresh, err := w.queue.FilterFreshRiders(ctx, eligible)
	if err != nil {
		return false, err
	}
	for _, riderID := range fresh {
		tried[riderID] = struct{}{}
		_, err := w.offers.CreateOffer(ctx, orderID, cityID, riderID)
		if err == nil {
			return true, nil
		}
		switch {
		case isJobStopError(err):
			return true, nil
		case isCandidateSkipError(err):
			continue
		default:
			return false, err
		}
	}
	return false, nil
}

func isJobStopError(err error) bool {
	return errors.Is(err, ErrOrderNotFound) ||
		errors.Is(err, ErrCityMismatch) ||
		errors.Is(err, ErrOrderNotDispatchable) ||
		errors.Is(err, ErrOrderHasActiveOffer)
}

func isCandidateSkipError(err error) bool {
	return errors.Is(err, ErrRiderAtCapacity) ||
		errors.Is(err, ErrRiderUnavailable)
}

func sleepWithContext(ctx context.Context, d time.Duration) {
	if d <= 0 {
		return
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-timer.C:
	}
}
