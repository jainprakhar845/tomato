package redis

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	goredis "github.com/redis/go-redis/v9"
)

// DefaultOrderGeoTTL is the TTL for ordergeo:{order_id} hashes (PLAN §6).
const DefaultOrderGeoTTL = 7200 * time.Second

// DefaultTrackingScanCount is the Redis SCAN hint used when enumerating
// orders_of:rider:* and ordergeo:* keys for stale-entry pruning.
const DefaultTrackingScanCount int64 = 200

// RiderOrderMembers holds one rider id discovered from orders_of:rider:* and
// the order ids currently in that Redis set.
type RiderOrderMembers struct {
	RiderID  string
	OrderIDs []string
}

const (
	ordersOfRiderPrefix = "orders_of:rider:"
	orderGeoPrefix      = "ordergeo:"
)

// OrderGeo holds an order's geometry and status cached in ordergeo:{order_id}
// so the ping handler can compute ETAs without reading Postgres (PLAN §6, §10).
type OrderGeo struct {
	RestLat float64
	RestLng float64
	DestLat float64
	DestLng float64
	Status  string
}

// RiderOrderGeo pairs an order id from orders_of:rider:{rider_id} with its
// cached ordergeo: hash. HasGeo is false when ordergeo:{order_id} is missing or
// incomplete.
type RiderOrderGeo struct {
	OrderID string
	Geo     OrderGeo
	HasGeo  bool
}

// RiderPos holds a rider's last recorded location and server receive time (in
// Unix milliseconds) from pos:{rider_id}.
type RiderPos struct {
	Lat float64
	Lng float64
	TS  int64
}

// TrackingStore manages Redis hot-path tracking keys (orders_of:, ordergeo:,
// pos:) and pub/sub event publishing on events:order:{order_id} (PLAN §6, §10).
type TrackingStore struct {
	client      *goredis.Client
	orderGeoTTL time.Duration
}

// NewTrackingStore returns a TrackingStore backed by client.
func NewTrackingStore(client *goredis.Client) *TrackingStore {
	return &TrackingStore{
		client:      client,
		orderGeoTTL: DefaultOrderGeoTTL,
	}
}

// WithOrderGeoTTL configures the TTL applied to ordergeo:{order_id} hashes.
// Non-positive durations keep the current TTL.
func (s *TrackingStore) WithOrderGeoTTL(ttl time.Duration) *TrackingStore {
	if ttl > 0 {
		s.orderGeoTTL = ttl
	}
	return s
}

// AddRiderOrder adds orderID to orders_of:rider:{rider_id} and writes
// ordergeo:{order_id} with its TTL in one Redis transaction.
func (s *TrackingStore) AddRiderOrder(ctx context.Context, riderID, orderID string, geo OrderGeo) error {
	if s == nil || s.client == nil {
		return errors.New("redis: tracking store client is nil")
	}
	if err := validateTrackingIDs(riderID, orderID); err != nil {
		return err
	}
	if err := validateOrderGeo(geo); err != nil {
		return err
	}
	ttl := s.orderGeoTTL
	if ttl <= 0 {
		ttl = DefaultOrderGeoTTL
	}

	var (
		saddCmd *goredis.IntCmd
		hsetCmd *goredis.IntCmd
		expCmd  *goredis.BoolCmd
	)
	_, txErr := s.client.TxPipelined(ctx, func(pipe goredis.Pipeliner) error {
		saddCmd = pipe.SAdd(ctx, OrdersOfRiderKey(riderID), orderID)
		hsetCmd = pipe.HSet(ctx, OrderGeoKey(orderID),
			"rest_lat", formatFloat(geo.RestLat),
			"rest_lng", formatFloat(geo.RestLng),
			"dest_lat", formatFloat(geo.DestLat),
			"dest_lng", formatFloat(geo.DestLng),
			"status", geo.Status,
		)
		expCmd = pipe.Expire(ctx, OrderGeoKey(orderID), ttl)
		return nil
	})
	if err := sharedCommandError(txErr, saddCmd, hsetCmd, expCmd); err != nil {
		return fmt.Errorf("redis: add rider %s order %s tracking: %w", riderID, orderID, err)
	}
	if err := saddCmd.Err(); err != nil {
		return fmt.Errorf("redis: sadd orders_of for rider %s: %w", riderID, err)
	}
	if err := hsetCmd.Err(); err != nil {
		return fmt.Errorf("redis: hset ordergeo for order %s: %w", orderID, err)
	}
	if err := expCmd.Err(); err != nil {
		return fmt.Errorf("redis: expire ordergeo for order %s: %w", orderID, err)
	}
	return nil
}

// UpdateOrderGeoStatus updates the status field and refreshes the TTL of
// ordergeo:{order_id} only when the hash already exists, preventing creation
// of a partial hash without coordinates. It returns true when the hash existed
// and was updated.
func (s *TrackingStore) UpdateOrderGeoStatus(ctx context.Context, orderID, status string) (bool, error) {
	if s == nil || s.client == nil {
		return false, errors.New("redis: tracking store client is nil")
	}
	if strings.TrimSpace(orderID) == "" {
		return false, errors.New("redis: order_id is required")
	}
	if strings.TrimSpace(status) == "" {
		return false, errors.New("redis: status is required")
	}
	ttl := s.orderGeoTTL
	if ttl <= 0 {
		ttl = DefaultOrderGeoTTL
	}
	ttlSecs := int64(math.Ceil(ttl.Seconds()))
	if ttlSecs <= 0 {
		ttlSecs = int64(DefaultOrderGeoTTL.Seconds())
	}

	const script = `
if redis.call('EXISTS', KEYS[1]) == 0 then
  return 0
end
redis.call('HSET', KEYS[1], 'status', ARGV[1])
redis.call('EXPIRE', KEYS[1], tonumber(ARGV[2]))
return 1`
	updated, err := s.client.Eval(ctx, script, []string{OrderGeoKey(orderID)}, status, strconv.FormatInt(ttlSecs, 10)).Int64()
	if err != nil {
		return false, fmt.Errorf("redis: update ordergeo status for order %s: %w", orderID, err)
	}
	return updated == 1, nil
}

// RemoveRiderOrder removes orderID from orders_of:rider:{rider_id} without
// touching ordergeo:{order_id}. This is safe for revocations where the order
// remains READY and may already be assigned to a new rider.
func (s *TrackingStore) RemoveRiderOrder(ctx context.Context, riderID, orderID string) error {
	if s == nil || s.client == nil {
		return errors.New("redis: tracking store client is nil")
	}
	if err := validateTrackingIDs(riderID, orderID); err != nil {
		return err
	}
	if err := s.client.SRem(ctx, OrdersOfRiderKey(riderID), orderID).Err(); err != nil {
		return fmt.Errorf("redis: srem order %s from rider %s: %w", orderID, riderID, err)
	}
	return nil
}

// ClearOrderTracking removes orderID from orders_of:rider:{rider_id} and
// deletes ordergeo:{order_id}. Call only when the order is terminal
// (DELIVERED or CANCELLED) or confirmed to have no active assignment.
func (s *TrackingStore) ClearOrderTracking(ctx context.Context, riderID, orderID string) error {
	if s == nil || s.client == nil {
		return errors.New("redis: tracking store client is nil")
	}
	if err := validateTrackingIDs(riderID, orderID); err != nil {
		return err
	}
	var (
		sremCmd *goredis.IntCmd
		delCmd  *goredis.IntCmd
	)
	_, txErr := s.client.TxPipelined(ctx, func(pipe goredis.Pipeliner) error {
		sremCmd = pipe.SRem(ctx, OrdersOfRiderKey(riderID), orderID)
		delCmd = pipe.Del(ctx, OrderGeoKey(orderID))
		return nil
	})
	if err := sharedCommandError(txErr, sremCmd, delCmd); err != nil {
		return fmt.Errorf("redis: clear tracking for rider %s order %s: %w", riderID, orderID, err)
	}
	if err := sremCmd.Err(); err != nil {
		return fmt.Errorf("redis: srem order %s from rider %s: %w", orderID, riderID, err)
	}
	if err := delCmd.Err(); err != nil {
		return fmt.Errorf("redis: delete ordergeo for order %s: %w", orderID, err)
	}
	return nil
}

// DeleteOrderGeo deletes ordergeo:{order_id}. Call only when the order has no
// active assignment.
func (s *TrackingStore) DeleteOrderGeo(ctx context.Context, orderID string) error {
	if s == nil || s.client == nil {
		return errors.New("redis: tracking store client is nil")
	}
	if strings.TrimSpace(orderID) == "" {
		return errors.New("redis: order_id is required")
	}
	if err := s.client.Del(ctx, OrderGeoKey(orderID)).Err(); err != nil {
		return fmt.Errorf("redis: delete ordergeo for order %s: %w", orderID, err)
	}
	return nil
}

// ScanOrdersOfRiders scans all orders_of:rider:* keys in Redis (deduplicating
// keys across SCAN iterations) and returns each non-empty set's rider id and
// member order ids.
func (s *TrackingStore) ScanOrdersOfRiders(ctx context.Context, count int64) ([]RiderOrderMembers, error) {
	if s == nil || s.client == nil {
		return nil, errors.New("redis: tracking store client is nil")
	}
	if count <= 0 {
		count = DefaultTrackingScanCount
	}

	keys, err := s.scanKeys(ctx, ordersOfRiderPrefix+"*", count)
	if err != nil {
		return nil, fmt.Errorf("redis: scan %s*: %w", ordersOfRiderPrefix, err)
	}
	if len(keys) == 0 {
		return nil, nil
	}

	riderIDs := make([]string, 0, len(keys))
	cmds := make([]*goredis.StringSliceCmd, 0, len(keys))
	_, err = s.client.Pipelined(ctx, func(pipe goredis.Pipeliner) error {
		for _, key := range keys {
			riderID := strings.TrimPrefix(key, ordersOfRiderPrefix)
			if riderID == "" {
				continue
			}
			riderIDs = append(riderIDs, riderID)
			cmds = append(cmds, pipe.SMembers(ctx, key))
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("redis: pipeline smembers orders_of: %w", err)
	}

	out := make([]RiderOrderMembers, 0, len(cmds))
	for i, cmd := range cmds {
		members, err := cmd.Result()
		if err != nil {
			return nil, fmt.Errorf("redis: smembers orders_of for rider %s: %w", riderIDs[i], err)
		}
		if len(members) == 0 {
			continue
		}
		out = append(out, RiderOrderMembers{
			RiderID:  riderIDs[i],
			OrderIDs: members,
		})
	}
	return out, nil
}

// ScanOrderGeoIDs scans all ordergeo:* keys in Redis (deduplicating keys
// across SCAN iterations) and returns their order ids.
func (s *TrackingStore) ScanOrderGeoIDs(ctx context.Context, count int64) ([]string, error) {
	if s == nil || s.client == nil {
		return nil, errors.New("redis: tracking store client is nil")
	}
	if count <= 0 {
		count = DefaultTrackingScanCount
	}

	keys, err := s.scanKeys(ctx, orderGeoPrefix+"*", count)
	if err != nil {
		return nil, fmt.Errorf("redis: scan %s*: %w", orderGeoPrefix, err)
	}
	ids := make([]string, 0, len(keys))
	for _, key := range keys {
		id := strings.TrimPrefix(key, orderGeoPrefix)
		if id != "" {
			ids = append(ids, id)
		}
	}
	return ids, nil
}

func (s *TrackingStore) scanKeys(ctx context.Context, pattern string, count int64) ([]string, error) {
	var (
		cursor uint64
		keys   []string
	)
	seen := make(map[string]struct{})
	for {
		batch, next, err := s.client.Scan(ctx, cursor, pattern, count).Result()
		if err != nil {
			return nil, err
		}
		for _, k := range batch {
			if _, ok := seen[k]; ok {
				continue
			}
			seen[k] = struct{}{}
			keys = append(keys, k)
		}
		cursor = next
		if cursor == 0 {
			return keys, nil
		}
	}
}

// ListRiderOrdersWithGeo returns every order id currently in
// orders_of:rider:{rider_id} along with its ordergeo: hash (fetched in one
// Redis pipeline, zero Postgres reads). Missing or incomplete ordergeo: hashes
// are returned with HasGeo=false so callers still emit location without ETA.
func (s *TrackingStore) ListRiderOrdersWithGeo(ctx context.Context, riderID string) ([]RiderOrderGeo, error) {
	if s == nil || s.client == nil {
		return nil, errors.New("redis: tracking store client is nil")
	}
	if strings.TrimSpace(riderID) == "" {
		return nil, errors.New("redis: rider_id is required")
	}

	orderIDs, err := s.client.SMembers(ctx, OrdersOfRiderKey(riderID)).Result()
	if err != nil {
		return nil, fmt.Errorf("redis: smembers orders_of for rider %s: %w", riderID, err)
	}
	if len(orderIDs) == 0 {
		return nil, nil
	}

	cmds := make([]*goredis.MapStringStringCmd, len(orderIDs))
	_, err = s.client.Pipelined(ctx, func(pipe goredis.Pipeliner) error {
		for i, orderID := range orderIDs {
			cmds[i] = pipe.HGetAll(ctx, OrderGeoKey(orderID))
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("redis: pipeline hgetall ordergeo for rider %s: %w", riderID, err)
	}

	out := make([]RiderOrderGeo, 0, len(orderIDs))
	for i, cmd := range cmds {
		fields, err := cmd.Result()
		if err != nil {
			return nil, fmt.Errorf("redis: hgetall ordergeo for order %s: %w", orderIDs[i], err)
		}
		geo, ok := parseOrderGeo(fields)
		out = append(out, RiderOrderGeo{
			OrderID: orderIDs[i],
			Geo:     geo,
			HasGeo:  ok,
		})
	}
	return out, nil
}

// GetOrderGeo reads ordergeo:{order_id}. It returns found=false when the hash
// is missing or incomplete.
func (s *TrackingStore) GetOrderGeo(ctx context.Context, orderID string) (OrderGeo, bool, error) {
	if s == nil || s.client == nil {
		return OrderGeo{}, false, errors.New("redis: tracking store client is nil")
	}
	if strings.TrimSpace(orderID) == "" {
		return OrderGeo{}, false, errors.New("redis: order_id is required")
	}
	fields, err := s.client.HGetAll(ctx, OrderGeoKey(orderID)).Result()
	if err != nil {
		return OrderGeo{}, false, fmt.Errorf("redis: hgetall ordergeo for order %s: %w", orderID, err)
	}
	geo, ok := parseOrderGeo(fields)
	return geo, ok, nil
}

// GetRiderPos reads pos:{rider_id}. It returns found=false when the hash is
// missing or incomplete so callers never fabricate location data (PLAN §10).
func (s *TrackingStore) GetRiderPos(ctx context.Context, riderID string) (RiderPos, bool, error) {
	if s == nil || s.client == nil {
		return RiderPos{}, false, errors.New("redis: tracking store client is nil")
	}
	if strings.TrimSpace(riderID) == "" {
		return RiderPos{}, false, errors.New("redis: rider_id is required")
	}
	fields, err := s.client.HGetAll(ctx, PosKey(riderID)).Result()
	if err != nil {
		return RiderPos{}, false, fmt.Errorf("redis: hgetall pos for rider %s: %w", riderID, err)
	}
	if len(fields) == 0 {
		return RiderPos{}, false, nil
	}
	lat, err := parseFiniteCoord(fields["lat"], -90, 90)
	if err != nil {
		return RiderPos{}, false, nil
	}
	lng, err := parseFiniteCoord(fields["lng"], -180, 180)
	if err != nil {
		return RiderPos{}, false, nil
	}
	tsRaw, ok := fields["ts"]
	if !ok || strings.TrimSpace(tsRaw) == "" {
		return RiderPos{}, false, nil
	}
	ts, err := strconv.ParseInt(tsRaw, 10, 64)
	if err != nil {
		return RiderPos{}, false, nil
	}
	return RiderPos{Lat: lat, Lng: lng, TS: ts}, true, nil
}

// PublishOrderEvent publishes payload to events:order:{order_id}.
func (s *TrackingStore) PublishOrderEvent(ctx context.Context, orderID string, payload []byte) error {
	if s == nil || s.client == nil {
		return errors.New("redis: tracking store client is nil")
	}
	if strings.TrimSpace(orderID) == "" {
		return errors.New("redis: order_id is required")
	}
	if err := s.client.Publish(ctx, OrderEventsChannel(orderID), payload).Err(); err != nil {
		return fmt.Errorf("redis: publish event for order %s: %w", orderID, err)
	}
	return nil
}

func validateTrackingIDs(riderID, orderID string) error {
	if strings.TrimSpace(riderID) == "" || strings.TrimSpace(orderID) == "" {
		return errors.New("redis: rider_id and order_id are required")
	}
	return nil
}

func validateOrderGeo(geo OrderGeo) error {
	if err := validateCoordinates(geo.RestLat, geo.RestLng); err != nil {
		return fmt.Errorf("redis: invalid restaurant coordinates: %w", err)
	}
	if err := validateCoordinates(geo.DestLat, geo.DestLng); err != nil {
		return fmt.Errorf("redis: invalid destination coordinates: %w", err)
	}
	if strings.TrimSpace(geo.Status) == "" {
		return errors.New("redis: ordergeo status is required")
	}
	return nil
}

func parseOrderGeo(fields map[string]string) (OrderGeo, bool) {
	if len(fields) == 0 {
		return OrderGeo{}, false
	}
	restLat, err := parseFiniteCoord(fields["rest_lat"], -90, 90)
	if err != nil {
		return OrderGeo{}, false
	}
	restLng, err := parseFiniteCoord(fields["rest_lng"], -180, 180)
	if err != nil {
		return OrderGeo{}, false
	}
	destLat, err := parseFiniteCoord(fields["dest_lat"], -90, 90)
	if err != nil {
		return OrderGeo{}, false
	}
	destLng, err := parseFiniteCoord(fields["dest_lng"], -180, 180)
	if err != nil {
		return OrderGeo{}, false
	}
	status := strings.TrimSpace(fields["status"])
	if status == "" {
		return OrderGeo{}, false
	}
	return OrderGeo{
		RestLat: restLat,
		RestLng: restLng,
		DestLat: destLat,
		DestLng: destLng,
		Status:  status,
	}, true
}

func parseFiniteCoord(raw string, minVal, maxVal float64) (float64, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 0, errors.New("missing coordinate")
	}
	v, err := strconv.ParseFloat(raw, 64)
	if err != nil || math.IsNaN(v) || math.IsInf(v, 0) || v < minVal || v > maxVal {
		return 0, errors.New("invalid coordinate")
	}
	return v, nil
}

func formatFloat(v float64) string {
	if v == 0 {
		v = 0
	}
	return strconv.FormatFloat(v, 'f', -1, 64)
}
