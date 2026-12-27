package dispatch

import (
	"context"
	"errors"
	"fmt"
	"log"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	platformredis "github.com/jainprakhar845/tomato/internal/platform/redis"
	"github.com/jainprakhar845/tomato/internal/tracking"
)

const (
	// DefaultChannelRebuildInterval is the rider-channel-set rebuild interval
	// from PLAN §8.7.
	DefaultChannelRebuildInterval = 30 * time.Second
	// DefaultChannelScanCount is the Redis SCAN COUNT hint used when pruning
	// stale orders_of:rider:* and ordergeo:* keys.
	DefaultChannelScanCount = platformredis.DefaultTrackingScanCount
)

// ActiveChannelEntry is one ACTIVE assignment joined with its order and
// restaurant coordinates, used to rebuild orders_of: and ordergeo:.
type ActiveChannelEntry struct {
	OrderID string
	RiderID string
	Geo     tracking.OrderGeo
}

type channelRebuildStore interface {
	ListActiveChannels(ctx context.Context) ([]ActiveChannelEntry, error)
	FilterOwnedRiderIDs(ctx context.Context, riderIDs []string) (map[string]struct{}, error)
	FilterOwnedOrderIDs(ctx context.Context, orderIDs []string) (map[string]struct{}, error)
	ListActiveAssignmentsForRiders(ctx context.Context, riderIDs []string) (map[string]map[string]struct{}, error)
	FilterOrdersWithActiveAssignment(ctx context.Context, orderIDs []string) (map[string]struct{}, error)
}

type channelRebuildRedis interface {
	AddRiderOrder(ctx context.Context, riderID, orderID string, geo tracking.OrderGeo) error
	RemoveRiderOrder(ctx context.Context, riderID, orderID string) error
	DeleteOrderGeo(ctx context.Context, orderID string) error
	ScanOrdersOfRiders(ctx context.Context, count int64) ([]platformredis.RiderOrderMembers, error)
	ScanOrderGeoIDs(ctx context.Context, count int64) ([]string, error)
}

// ChannelRebuildStore owns the Postgres queries for ChannelRebuildSweeper.
type ChannelRebuildStore struct {
	pool *pgxpool.Pool
}

// NewChannelRebuildStore returns a ChannelRebuildStore backed by pool.
func NewChannelRebuildStore(pool *pgxpool.Pool) *ChannelRebuildStore {
	return &ChannelRebuildStore{pool: pool}
}

// ListActiveChannels returns ACTIVE assignments linked to READY or PICKED_UP
// orders together with restaurant and delivery coordinates.
func (s *ChannelRebuildStore) ListActiveChannels(ctx context.Context) ([]ActiveChannelEntry, error) {
	if s == nil || s.pool == nil {
		return nil, errors.New("dispatch: channel rebuild store pool is nil")
	}

	rows, err := s.pool.Query(ctx, `
SELECT
  a.order_id,
  a.rider_id,
  r.lat,
  r.lng,
  o.delivery_lat,
  o.delivery_lng,
  o.status
FROM assignments a
JOIN orders o
  ON o.id = a.order_id
 AND o.active_assignment_id = a.id
JOIN restaurants r
  ON r.id = o.restaurant_id
WHERE a.status = 'ACTIVE'
  AND o.status IN ('READY', 'PICKED_UP')`)
	if err != nil {
		return nil, fmt.Errorf("dispatch: list active channels: %w", err)
	}
	defer rows.Close()

	var entries []ActiveChannelEntry
	for rows.Next() {
		var e ActiveChannelEntry
		if err := rows.Scan(
			&e.OrderID,
			&e.RiderID,
			&e.Geo.RestLat,
			&e.Geo.RestLng,
			&e.Geo.DestLat,
			&e.Geo.DestLng,
			&e.Geo.Status,
		); err != nil {
			return nil, fmt.Errorf("dispatch: scan active channel: %w", err)
		}
		entries = append(entries, e)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("dispatch: iterate active channels: %w", err)
	}
	return entries, nil
}

// FilterOwnedRiderIDs returns the subset of riderIDs that exist in this
// database. Scoping stale-key pruning to owned riders prevents interference
// across isolated schemas sharing a test Redis instance.
func (s *ChannelRebuildStore) FilterOwnedRiderIDs(ctx context.Context, riderIDs []string) (map[string]struct{}, error) {
	return s.queryIDSet(ctx, `SELECT id::text FROM riders WHERE id = ANY($1::uuid[])`, "owned riders", riderIDs)
}

// FilterOwnedOrderIDs returns the subset of orderIDs that exist in this
// database.
func (s *ChannelRebuildStore) FilterOwnedOrderIDs(ctx context.Context, orderIDs []string) (map[string]struct{}, error) {
	return s.queryIDSet(ctx, `SELECT id::text FROM orders WHERE id = ANY($1::uuid[])`, "owned orders", orderIDs)
}

// ListActiveAssignmentsForRiders returns the currently ACTIVE order ids for
// each rider in riderIDs, re-read immediately before pruning orders_of:.
func (s *ChannelRebuildStore) ListActiveAssignmentsForRiders(ctx context.Context, riderIDs []string) (map[string]map[string]struct{}, error) {
	if s == nil || s.pool == nil {
		return nil, errors.New("dispatch: channel rebuild store pool is nil")
	}
	valid := filterUUIDs(riderIDs)
	out := make(map[string]map[string]struct{})
	if len(valid) == 0 {
		return out, nil
	}

	rows, err := s.pool.Query(ctx, `
SELECT rider_id::text, order_id::text
FROM assignments
WHERE status = 'ACTIVE'
  AND rider_id = ANY($1::uuid[])`, valid)
	if err != nil {
		return nil, fmt.Errorf("dispatch: list active assignments for riders: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var riderID, orderID string
		if err := rows.Scan(&riderID, &orderID); err != nil {
			return nil, fmt.Errorf("dispatch: scan active rider assignment: %w", err)
		}
		set, ok := out[riderID]
		if !ok {
			set = make(map[string]struct{})
			out[riderID] = set
		}
		set[orderID] = struct{}{}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("dispatch: iterate active rider assignments: %w", err)
	}
	return out, nil
}

// FilterOrdersWithActiveAssignment returns the subset of orderIDs that
// currently have an ACTIVE assignment in this database.
func (s *ChannelRebuildStore) FilterOrdersWithActiveAssignment(ctx context.Context, orderIDs []string) (map[string]struct{}, error) {
	return s.queryIDSet(ctx, `
SELECT DISTINCT order_id::text
FROM assignments
WHERE status = 'ACTIVE'
  AND order_id = ANY($1::uuid[])`, "active order assignments", orderIDs)
}

func (s *ChannelRebuildStore) queryIDSet(ctx context.Context, query, label string, ids []string) (map[string]struct{}, error) {
	if s == nil || s.pool == nil {
		return nil, errors.New("dispatch: channel rebuild store pool is nil")
	}
	valid := filterUUIDs(ids)
	out := make(map[string]struct{}, len(valid))
	if len(valid) == 0 {
		return out, nil
	}

	rows, err := s.pool.Query(ctx, query, valid)
	if err != nil {
		return nil, fmt.Errorf("dispatch: query %s: %w", label, err)
	}
	defer rows.Close()

	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("dispatch: scan %s: %w", label, err)
		}
		out[id] = struct{}{}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("dispatch: iterate %s: %w", label, err)
	}
	return out, nil
}

func filterUUIDs(ids []string) []string {
	seen := make(map[string]struct{}, len(ids))
	out := make([]string, 0, len(ids))
	for _, raw := range ids {
		id := strings.ToLower(strings.TrimSpace(raw))
		if !isUUID(id) {
			continue
		}
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		out = append(out, id)
	}
	return out
}

// ChannelRebuildSweeper periodically rebuilds Redis orders_of:rider:{rider_id}
// sets and ordergeo:{order_id} hashes (refreshing TTL) from Postgres ACTIVE
// assignments, and scans Redis to prune any stale orders_of: and ordergeo:
// entries belonging to this database regardless of how long ago the assignment
// ended (PLAN §6, §8.7).
type ChannelRebuildSweeper struct {
	store     channelRebuildStore
	redis     channelRebuildRedis
	interval  time.Duration
	scanCount int64
}

// NewChannelRebuildSweeper creates a ChannelRebuildSweeper backed by pool and
// redisStore.
func NewChannelRebuildSweeper(pool *pgxpool.Pool, redisStore channelRebuildRedis) *ChannelRebuildSweeper {
	var store channelRebuildStore
	if pool != nil {
		store = NewChannelRebuildStore(pool)
	}
	return newChannelRebuildSweeperWithDeps(store, redisStore)
}

func newChannelRebuildSweeperWithDeps(store channelRebuildStore, redisStore channelRebuildRedis) *ChannelRebuildSweeper {
	return &ChannelRebuildSweeper{
		store:     store,
		redis:     redisStore,
		interval:  DefaultChannelRebuildInterval,
		scanCount: DefaultChannelScanCount,
	}
}

// WithInterval configures the sweep interval. Non-positive values are ignored.
func (s *ChannelRebuildSweeper) WithInterval(d time.Duration) *ChannelRebuildSweeper {
	if d > 0 {
		s.interval = d
	}
	return s
}

// WithScanCount configures the Redis SCAN COUNT hint. Non-positive values are
// ignored.
func (s *ChannelRebuildSweeper) WithScanCount(count int64) *ChannelRebuildSweeper {
	if count > 0 {
		s.scanCount = count
	}
	return s
}

// SweepOnce refreshes orders_of: and ordergeo: for every ACTIVE assignment and
// scans Redis to prune stale orders_of:rider:* members and ordergeo:* hashes
// belonging to this database (regardless of assignment age). Per-entry Redis
// errors are collected via errors.Join without aborting the rest of the pass.
// It returns the number of active entries refreshed.
func (s *ChannelRebuildSweeper) SweepOnce(ctx context.Context) (int, error) {
	if s == nil || s.store == nil || s.redis == nil {
		return 0, errors.New("dispatch: channel rebuild sweeper dependencies are not configured")
	}

	var (
		rebuilt int
		errs    []error
	)

	activeByRider := make(map[string]map[string]struct{})
	activeOrders := make(map[string]struct{})
	active, err := s.store.ListActiveChannels(ctx)
	if err != nil {
		errs = append(errs, err)
	} else {
		for _, entry := range active {
			rID := strings.ToLower(entry.RiderID)
			oID := strings.ToLower(entry.OrderID)
			if set, ok := activeByRider[rID]; ok {
				set[oID] = struct{}{}
			} else {
				activeByRider[rID] = map[string]struct{}{oID: {}}
			}
			activeOrders[oID] = struct{}{}

			if err := s.redis.AddRiderOrder(ctx, entry.RiderID, entry.OrderID, entry.Geo); err != nil {
				errs = append(errs, fmt.Errorf("dispatch: rebuild channel for order %s rider %s: %w", entry.OrderID, entry.RiderID, err))
				continue
			}
			rebuilt++
		}
	}

	if err := s.pruneStaleRiderOrders(ctx, activeByRider); err != nil {
		errs = append(errs, err)
	}
	if err := s.pruneStaleOrderGeos(ctx, activeOrders); err != nil {
		errs = append(errs, err)
	}

	return rebuilt, errors.Join(errs...)
}

func (s *ChannelRebuildSweeper) pruneStaleRiderOrders(ctx context.Context, activeByRider map[string]map[string]struct{}) error {
	riderSets, err := s.redis.ScanOrdersOfRiders(ctx, s.scanCount)
	if err != nil {
		return err
	}
	if len(riderSets) == 0 {
		return nil
	}

	// Find riders that hold at least one member not in the active snapshot.
	candidateRiders := make([]string, 0)
	byRider := make(map[string][]string, len(riderSets))
	for _, rs := range riderSets {
		rID := strings.ToLower(rs.RiderID)
		if !isUUID(rID) {
			continue
		}
		activeSet := activeByRider[rID]
		var suspects []string
		for _, orderID := range rs.OrderIDs {
			if _, ok := activeSet[strings.ToLower(orderID)]; !ok {
				suspects = append(suspects, orderID)
			}
		}
		if len(suspects) > 0 {
			candidateRiders = append(candidateRiders, rID)
			byRider[rID] = suspects
		}
	}
	if len(candidateRiders) == 0 {
		return nil
	}

	ownedRiders, err := s.store.FilterOwnedRiderIDs(ctx, candidateRiders)
	if err != nil {
		return err
	}
	if len(ownedRiders) == 0 {
		return nil
	}
	ownedList := make([]string, 0, len(ownedRiders))
	for id := range ownedRiders {
		ownedList = append(ownedList, id)
	}

	// Re-check ACTIVE assignments immediately before SREM so an assignment
	// committed during the sweep is never removed.
	freshActive, err := s.store.ListActiveAssignmentsForRiders(ctx, ownedList)
	if err != nil {
		return err
	}

	var errs []error
	for _, rID := range ownedList {
		activeSet := freshActive[rID]
		for _, orderID := range byRider[rID] {
			if _, stillActive := activeSet[strings.ToLower(orderID)]; stillActive {
				continue
			}
			if err := s.redis.RemoveRiderOrder(ctx, rID, orderID); err != nil {
				errs = append(errs, fmt.Errorf("dispatch: prune orders_of for order %s rider %s: %w", orderID, rID, err))
			}
		}
	}
	return errors.Join(errs...)
}

func (s *ChannelRebuildSweeper) pruneStaleOrderGeos(ctx context.Context, activeOrders map[string]struct{}) error {
	geoIDs, err := s.redis.ScanOrderGeoIDs(ctx, s.scanCount)
	if err != nil {
		return err
	}
	if len(geoIDs) == 0 {
		return nil
	}

	candidates := make([]string, 0)
	for _, rawID := range geoIDs {
		id := strings.ToLower(rawID)
		if !isUUID(id) {
			continue
		}
		if _, ok := activeOrders[id]; !ok {
			candidates = append(candidates, id)
		}
	}
	if len(candidates) == 0 {
		return nil
	}

	ownedOrders, err := s.store.FilterOwnedOrderIDs(ctx, candidates)
	if err != nil {
		return err
	}
	if len(ownedOrders) == 0 {
		return nil
	}
	ownedList := make([]string, 0, len(ownedOrders))
	for id := range ownedOrders {
		ownedList = append(ownedList, id)
	}

	// Re-check ACTIVE assignments immediately before DEL so a newly accepted
	// order's ordergeo: is preserved.
	freshActiveOrders, err := s.store.FilterOrdersWithActiveAssignment(ctx, ownedList)
	if err != nil {
		return err
	}

	var errs []error
	for _, orderID := range ownedList {
		if _, stillActive := freshActiveOrders[orderID]; stillActive {
			continue
		}
		if err := s.redis.DeleteOrderGeo(ctx, orderID); err != nil {
			errs = append(errs, fmt.Errorf("dispatch: prune ordergeo for order %s: %w", orderID, err))
		}
	}
	return errors.Join(errs...)
}

// Run executes SweepOnce on the configured interval until ctx is cancelled.
func (s *ChannelRebuildSweeper) Run(ctx context.Context) {
	interval := s.interval
	if interval <= 0 {
		interval = DefaultChannelRebuildInterval
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if _, err := s.SweepOnce(ctx); err != nil && ctx.Err() == nil {
				log.Printf("dispatch: channel rebuild sweep: %v", err)
			}
		}
	}
}
