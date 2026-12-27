package dispatch

import (
	"context"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	// DefaultOfflineSweepInterval is the offline-riders sweep interval from
	// PLAN §8.7.
	DefaultOfflineSweepInterval = 5 * time.Second
	// DefaultOfflineSweepBatchSize bounds how many online riders are loaded
	// from Postgres and checked in one Redis pipeline batch.
	DefaultOfflineSweepBatchSize = 500
)

// OnlineRider is one row read by the offline sweep before checking Redis
// presence.
type OnlineRider struct {
	ID          string
	CityID      string
	OnlineEpoch int64
}

// GeoCleanup is a rider whose offline CAS succeeded in Postgres but whose GEO
// removal from Redis has not yet been confirmed.
type GeoCleanup struct {
	RiderID string
	CityID  string
}

type offlineRiderStore interface {
	ListOnlineRidersBatch(ctx context.Context, afterID string, limit int) ([]OnlineRider, error)
	MarkOffline(ctx context.Context, riderID string, expectedEpoch int64) (bool, error)
	ListPendingGeoCleanups(ctx context.Context, afterID string, limit int) ([]GeoCleanup, error)
	DeletePendingGeoCleanup(ctx context.Context, riderID string) error
}

type offlinePresenceStore interface {
	FindMissingPings(ctx context.Context, riderIDs []string, batchSize int) ([]string, error)
	RemoveFromGeo(ctx context.Context, cityID, riderID string) error
	RemoveFromGeoIfPingMissing(ctx context.Context, cityID, riderID string) (bool, error)
}

// OfflineStore owns the Postgres queries for the offline-riders sweep.
type OfflineStore struct {
	pool *pgxpool.Pool
}

// NewOfflineStore returns an OfflineStore backed by pool.
func NewOfflineStore(pool *pgxpool.Pool) *OfflineStore {
	return &OfflineStore{pool: pool}
}

// ListOnlineRidersBatch returns up to limit riders with is_online = true using
// keyset pagination ordered by id.
func (s *OfflineStore) ListOnlineRidersBatch(ctx context.Context, afterID string, limit int) ([]OnlineRider, error) {
	if s == nil || s.pool == nil {
		return nil, errors.New("dispatch: offline store pool is nil")
	}
	if limit <= 0 {
		limit = DefaultOfflineSweepBatchSize
	}

	var (
		rows pgx.Rows
		err  error
	)
	if afterID == "" {
		rows, err = s.pool.Query(ctx, `
SELECT id, city_id, online_epoch
FROM riders
WHERE is_online = true
ORDER BY id
LIMIT $1`, limit)
	} else {
		rows, err = s.pool.Query(ctx, `
SELECT id, city_id, online_epoch
FROM riders
WHERE is_online = true AND id > $1
ORDER BY id
LIMIT $2`, afterID, limit)
	}
	if err != nil {
		return nil, fmt.Errorf("dispatch: list online riders: %w", err)
	}
	defer rows.Close()

	var riders []OnlineRider
	for rows.Next() {
		var r OnlineRider
		if err := rows.Scan(&r.ID, &r.CityID, &r.OnlineEpoch); err != nil {
			return nil, fmt.Errorf("dispatch: scan online rider: %w", err)
		}
		riders = append(riders, r)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("dispatch: iterate online riders: %w", err)
	}
	return riders, nil
}

// MarkOffline marks riderID offline only if it is still online with the
// expected online_epoch (PLAN §8.7 compare-and-set). A return value of false
// means a concurrent ping advanced online_epoch or another sweep already
// marked the rider offline; the caller must not remove the rider from GEO.
func (s *OfflineStore) MarkOffline(ctx context.Context, riderID string, expectedEpoch int64) (bool, error) {
	if s == nil || s.pool == nil {
		return false, errors.New("dispatch: offline store pool is nil")
	}
	var marked int
	if err := s.pool.QueryRow(ctx, `
WITH marked AS (
  UPDATE riders
  SET is_online = false
  WHERE id = $1 AND is_online = true AND online_epoch = $2
  RETURNING id, city_id
), pending AS (
  INSERT INTO rider_geo_cleanup (rider_id, city_id)
  SELECT id, city_id FROM marked
  ON CONFLICT (rider_id) DO UPDATE SET city_id = EXCLUDED.city_id
  RETURNING rider_id
)
SELECT count(*) FROM marked`, riderID, expectedEpoch).Scan(&marked); err != nil {
		return false, fmt.Errorf("dispatch: mark rider %s offline: %w", riderID, err)
	}
	return marked == 1, nil
}

// ListPendingGeoCleanups returns up to limit pending GEO removals using keyset
// pagination ordered by rider_id.
func (s *OfflineStore) ListPendingGeoCleanups(ctx context.Context, afterID string, limit int) ([]GeoCleanup, error) {
	if s == nil || s.pool == nil {
		return nil, errors.New("dispatch: offline store pool is nil")
	}
	if limit <= 0 {
		limit = DefaultOfflineSweepBatchSize
	}

	var (
		rows pgx.Rows
		err  error
	)
	if afterID == "" {
		rows, err = s.pool.Query(ctx, `
SELECT rider_id, city_id
FROM rider_geo_cleanup
ORDER BY rider_id
LIMIT $1`, limit)
	} else {
		rows, err = s.pool.Query(ctx, `
SELECT rider_id, city_id
FROM rider_geo_cleanup
WHERE rider_id > $1
ORDER BY rider_id
LIMIT $2`, afterID, limit)
	}
	if err != nil {
		return nil, fmt.Errorf("dispatch: list pending GEO cleanups: %w", err)
	}
	defer rows.Close()

	var cleanups []GeoCleanup
	for rows.Next() {
		var c GeoCleanup
		if err := rows.Scan(&c.RiderID, &c.CityID); err != nil {
			return nil, fmt.Errorf("dispatch: scan pending GEO cleanup: %w", err)
		}
		cleanups = append(cleanups, c)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("dispatch: iterate pending GEO cleanups: %w", err)
	}
	return cleanups, nil
}

// DeletePendingGeoCleanup clears a pending GEO removal after Redis confirmed
// it (or after the rider's next ping cleared it in MarkOnline).
func (s *OfflineStore) DeletePendingGeoCleanup(ctx context.Context, riderID string) error {
	if s == nil || s.pool == nil {
		return errors.New("dispatch: offline store pool is nil")
	}
	if _, err := s.pool.Exec(ctx, `
DELETE FROM rider_geo_cleanup
WHERE rider_id = $1`, riderID); err != nil {
		return fmt.Errorf("dispatch: delete pending GEO cleanup for rider %s: %w", riderID, err)
	}
	return nil
}

// OfflineSweeper marks riders offline in Postgres when their Redis ping key
// has expired and removes them from geo:riders:{city_id} only when the
// online_epoch compare-and-set succeeds (PLAN §8.7).
//
// OUT-OF-BRIEF: A8 (online_epoch CAS between ping path and offline sweep; see
// docs/ambiguous-not-focused.md).
type OfflineSweeper struct {
	store     offlineRiderStore
	presence  offlinePresenceStore
	interval  time.Duration
	batchSize int
}

// NewOfflineSweeper creates an OfflineSweeper backed by pool and presence.
func NewOfflineSweeper(pool *pgxpool.Pool, presence offlinePresenceStore) *OfflineSweeper {
	var store offlineRiderStore
	if pool != nil {
		store = NewOfflineStore(pool)
	}
	return newOfflineSweeperWithDeps(store, presence)
}

func newOfflineSweeperWithDeps(store offlineRiderStore, presence offlinePresenceStore) *OfflineSweeper {
	return &OfflineSweeper{
		store:     store,
		presence:  presence,
		interval:  DefaultOfflineSweepInterval,
		batchSize: DefaultOfflineSweepBatchSize,
	}
}

// WithInterval configures the sweep interval. Non-positive values are ignored.
func (s *OfflineSweeper) WithInterval(d time.Duration) *OfflineSweeper {
	if d > 0 {
		s.interval = d
	}
	return s
}

// WithBatchSize configures how many online riders are scanned and checked in
// each batch. Non-positive values are ignored.
func (s *OfflineSweeper) WithBatchSize(n int) *OfflineSweeper {
	if n > 0 {
		s.batchSize = n
	}
	return s
}

// SweepOnce scans online riders in batches, checks ping:{rider_id} in batched
// Redis pipelines, applies the online_epoch CAS for missing keys, and removes
// the rider from GEO only when that CAS matched a row. It returns how many
// riders were marked offline in Postgres.
//
// pos:{rider_id} is deliberately left intact (PLAN §6): it has no TTL and
// serves as the assignment lease heartbeat.
func (s *OfflineSweeper) SweepOnce(ctx context.Context) (int, error) {
	if s == nil || s.store == nil || s.presence == nil {
		return 0, errors.New("dispatch: offline sweeper dependencies are not configured")
	}
	batchSize := s.batchSize
	if batchSize <= 0 {
		batchSize = DefaultOfflineSweepBatchSize
	}

	var (
		markedOffline int
		errs          []error
	)
	errs = append(errs, s.retryPendingGeoCleanups(ctx, batchSize)...)

	afterID := ""
	for {
		batch, err := s.store.ListOnlineRidersBatch(ctx, afterID, batchSize)
		if err != nil {
			errs = append(errs, err)
			return markedOffline, errors.Join(errs...)
		}
		if len(batch) == 0 {
			break
		}
		afterID = batch[len(batch)-1].ID

		ids := make([]string, len(batch))
		byID := make(map[string]OnlineRider, len(batch))
		for i, r := range batch {
			ids[i] = r.ID
			byID[r.ID] = r
		}

		missing, err := s.presence.FindMissingPings(ctx, ids, batchSize)
		if err != nil {
			errs = append(errs, fmt.Errorf("dispatch: find missing pings: %w", err))
			return markedOffline, errors.Join(errs...)
		}
		for _, riderID := range missing {
			rider, ok := byID[riderID]
			if !ok {
				continue
			}
			changed, err := s.store.MarkOffline(ctx, rider.ID, rider.OnlineEpoch)
			if err != nil {
				errs = append(errs, err)
				continue
			}
			if !changed {
				continue
			}
			markedOffline++
			if err := s.presence.RemoveFromGeo(ctx, rider.CityID, rider.ID); err != nil {
				// The pending row written by MarkOffline is retried by the next
				// sweep, so a Redis failure or worker crash cannot leave an
				// offline rider in GEO forever.
				errs = append(errs, fmt.Errorf("dispatch: remove offline rider %s from geo: %w", rider.ID, err))
				continue
			}
			if err := s.store.DeletePendingGeoCleanup(ctx, rider.ID); err != nil {
				errs = append(errs, err)
			}
		}

		if len(batch) < batchSize {
			break
		}
	}
	return markedOffline, errors.Join(errs...)
}

// retryPendingGeoCleanups finishes GEO removals for riders whose offline CAS
// succeeded but whose Redis removal failed or did not run before a crash. The
// Redis Lua guard keeps a rider who pinged back online in GEO.
func (s *OfflineSweeper) retryPendingGeoCleanups(ctx context.Context, batchSize int) []error {
	var (
		errs    []error
		afterID string
	)
	for {
		batch, err := s.store.ListPendingGeoCleanups(ctx, afterID, batchSize)
		if err != nil {
			return append(errs, err)
		}
		if len(batch) == 0 {
			return errs
		}
		afterID = batch[len(batch)-1].RiderID
		for _, c := range batch {
			removed, err := s.presence.RemoveFromGeoIfPingMissing(ctx, c.CityID, c.RiderID)
			if err != nil {
				errs = append(errs, fmt.Errorf("dispatch: retry remove offline rider %s from geo: %w", c.RiderID, err))
				continue
			}
			if !removed {
				// A live ping owns the GEO entry again; MarkOnline clears the
				// pending row in Postgres, so leave it for that path.
				continue
			}
			if err := s.store.DeletePendingGeoCleanup(ctx, c.RiderID); err != nil {
				errs = append(errs, err)
			}
		}
		if len(batch) < batchSize {
			return errs
		}
	}
}

// Run executes SweepOnce on the configured interval until ctx is cancelled.
func (s *OfflineSweeper) Run(ctx context.Context) {
	interval := s.interval
	if interval <= 0 {
		interval = DefaultOfflineSweepInterval
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if _, err := s.SweepOnce(ctx); err != nil && ctx.Err() == nil {
				log.Printf("dispatch: offline sweep: %v", err)
			}
		}
	}
}
