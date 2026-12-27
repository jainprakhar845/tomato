package redis

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	goredis "github.com/redis/go-redis/v9"
)

// ErrNoGroup is returned when XREADGROUP targets a stream or consumer group
// that does not exist (for example after a Redis flush or XGROUP DESTROY).
var ErrNoGroup = errors.New("redis: consumer group does not exist")

// DispatchJob represents one message read from a dispatch stream.
type DispatchJob struct {
	MessageID string
	OrderID   string
	CityID    string
}

// DispatchEnqueuer publishes READY-order dispatch jobs to a dispatch stream
// (default DispatchReadyStream). The stream is a wake-up signal; Postgres
// dispatch_state and the reconciler (T26) are the durability guarantee.
type DispatchEnqueuer struct {
	client *goredis.Client
	stream string
}

// NewDispatchEnqueuer returns a DispatchEnqueuer backed by client targeting
// DispatchReadyStream.
func NewDispatchEnqueuer(client *goredis.Client) *DispatchEnqueuer {
	return &DispatchEnqueuer{client: client, stream: DispatchReadyStream}
}

// WithStream overrides the target stream name (used by isolated tests).
func (e *DispatchEnqueuer) WithStream(stream string) *DispatchEnqueuer {
	if e != nil && strings.TrimSpace(stream) != "" {
		e.stream = stream
	}
	return e
}

// EnqueueReady appends one {order_id, city_id} job to the configured stream
// (default dispatch:ready). It never runs dispatch logic or selects a rider.
func (e *DispatchEnqueuer) EnqueueReady(ctx context.Context, orderID, cityID string) error {
	if e == nil || e.client == nil {
		return fmt.Errorf("redis: dispatch enqueuer client is nil")
	}
	if strings.TrimSpace(orderID) == "" || strings.TrimSpace(cityID) == "" {
		return fmt.Errorf("redis: order_id and city_id are required to enqueue dispatch job")
	}
	stream := e.stream
	if strings.TrimSpace(stream) == "" {
		stream = DispatchReadyStream
	}
	if err := e.client.XAdd(ctx, &goredis.XAddArgs{
		Stream: stream,
		Values: map[string]any{
			"order_id": orderID,
			"city_id":  cityID,
		},
	}).Err(); err != nil {
		return fmt.Errorf("redis: xadd %s for order %s: %w", stream, orderID, err)
	}
	return nil
}

// DispatchConsumer reads dispatch jobs from a Redis stream and searches nearby
// fresh riders in Redis GEO.
type DispatchConsumer struct {
	client *goredis.Client
}

// NewDispatchConsumer returns a DispatchConsumer backed by client.
func NewDispatchConsumer(client *goredis.Client) *DispatchConsumer {
	return &DispatchConsumer{client: client}
}

// EnsureGroup creates the consumer group at ID "0" (with MKSTREAM) so jobs
// enqueued before the worker started are still delivered. BUSYGROUP is ignored.
func (c *DispatchConsumer) EnsureGroup(ctx context.Context, stream, group string) error {
	if c == nil || c.client == nil {
		return fmt.Errorf("redis: dispatch consumer client is nil")
	}
	if strings.TrimSpace(stream) == "" || strings.TrimSpace(group) == "" {
		return fmt.Errorf("redis: stream and group are required")
	}
	err := c.client.XGroupCreateMkStream(ctx, stream, group, "0").Err()
	if err != nil && !strings.Contains(err.Error(), "BUSYGROUP") {
		return fmt.Errorf("redis: xgroup create %s %s: %w", stream, group, err)
	}
	return nil
}

// ReadJobs reads up to count new messages for consumer via XREADGROUP. It
// returns nil, nil on block timeout (redis.Nil) and wraps ErrNoGroup when the
// group is missing.
func (c *DispatchConsumer) ReadJobs(ctx context.Context, stream, group, consumer string, count int64, block time.Duration) ([]DispatchJob, error) {
	if c == nil || c.client == nil {
		return nil, fmt.Errorf("redis: dispatch consumer client is nil")
	}
	if count <= 0 {
		count = 1
	}
	streams, err := c.client.XReadGroup(ctx, &goredis.XReadGroupArgs{
		Group:    group,
		Consumer: consumer,
		Streams:  []string{stream, ">"},
		Count:    count,
		Block:    block,
	}).Result()
	if err != nil {
		if errors.Is(err, goredis.Nil) {
			return nil, nil
		}
		if strings.Contains(err.Error(), "NOGROUP") {
			return nil, fmt.Errorf("%w: %s/%s: %v", ErrNoGroup, stream, group, err)
		}
		return nil, fmt.Errorf("redis: xreadgroup %s/%s: %w", stream, group, err)
	}

	var jobs []DispatchJob
	for _, s := range streams {
		for _, msg := range s.Messages {
			jobs = append(jobs, DispatchJob{
				MessageID: msg.ID,
				OrderID:   stringField(msg.Values, "order_id"),
				CityID:    stringField(msg.Values, "city_id"),
			})
		}
	}
	return jobs, nil
}

// DefaultReclaimBatchSize bounds how many pending messages one XAUTOCLAIM
// call inspects.
const DefaultReclaimBatchSize int64 = 100

// ReclaimJobs reclaims pending messages idle for at least minIdle via
// XAUTOCLAIM, returning the reclaimed jobs and the next cursor ("0-0" when a
// scan pass completes). It wraps ErrNoGroup when the stream or group is
// missing.
func (c *DispatchConsumer) ReclaimJobs(ctx context.Context, stream, group, consumer, start string, minIdle time.Duration, count int64) ([]DispatchJob, string, error) {
	if c == nil || c.client == nil {
		return nil, "", fmt.Errorf("redis: dispatch consumer client is nil")
	}
	if strings.TrimSpace(stream) == "" || strings.TrimSpace(group) == "" || strings.TrimSpace(consumer) == "" {
		return nil, "", fmt.Errorf("redis: stream, group, and consumer are required")
	}
	if minIdle < 0 {
		return nil, "", fmt.Errorf("redis: minIdle must be non-negative, got %v", minIdle)
	}
	if strings.TrimSpace(start) == "" {
		start = "0-0"
	}
	if count <= 0 {
		count = DefaultReclaimBatchSize
	}
	msgs, next, err := c.client.XAutoClaim(ctx, &goredis.XAutoClaimArgs{
		Stream:   stream,
		Group:    group,
		Consumer: consumer,
		MinIdle:  minIdle,
		Start:    start,
		Count:    count,
	}).Result()
	if err != nil {
		if errors.Is(err, goredis.Nil) {
			return nil, "0-0", nil
		}
		if strings.Contains(err.Error(), "NOGROUP") {
			return nil, "", fmt.Errorf("%w: %s/%s: %v", ErrNoGroup, stream, group, err)
		}
		return nil, "", fmt.Errorf("redis: xautoclaim %s/%s: %w", stream, group, err)
	}
	jobs := make([]DispatchJob, 0, len(msgs))
	for _, msg := range msgs {
		jobs = append(jobs, DispatchJob{
			MessageID: msg.ID,
			OrderID:   stringField(msg.Values, "order_id"),
			CityID:    stringField(msg.Values, "city_id"),
		})
	}
	return jobs, next, nil
}

// Ack acknowledges one message in the consumer group.
func (c *DispatchConsumer) Ack(ctx context.Context, stream, group, msgID string) error {
	if c == nil || c.client == nil {
		return fmt.Errorf("redis: dispatch consumer client is nil")
	}
	if err := c.client.XAck(ctx, stream, group, msgID).Err(); err != nil {
		return fmt.Errorf("redis: xack %s/%s %s: %w", stream, group, msgID, err)
	}
	return nil
}

// SearchNearbyRiders returns rider IDs within radiusKm of (lat, lng) in cityID,
// ordered nearest first. Latitude is clamped to Redis GEO's indexable bounds
// using the same helper as RecordPing. No COUNT limit is applied so full
// riders near the restaurant cannot hide available riders farther within the
// radius.
func (c *DispatchConsumer) SearchNearbyRiders(ctx context.Context, cityID string, lat, lng, radiusKm float64) ([]string, error) {
	if c == nil || c.client == nil {
		return nil, fmt.Errorf("redis: dispatch consumer client is nil")
	}
	if err := validateCoordinates(lat, lng); err != nil {
		return nil, err
	}
	if radiusKm <= 0 {
		return nil, fmt.Errorf("redis: radiusKm must be positive, got %v", radiusKm)
	}
	results, err := c.client.GeoSearch(ctx, GeoRidersKey(strings.ToLower(strings.TrimSpace(cityID))), &goredis.GeoSearchQuery{
		Longitude:  lng,
		Latitude:   geoLatitude(lat),
		Radius:     radiusKm,
		RadiusUnit: "km",
		Sort:       "ASC",
	}).Result()
	if err != nil {
		return nil, fmt.Errorf("redis: geosearch city %s: %w", cityID, err)
	}
	riders := make([]string, 0, len(results))
	for _, id := range results {
		riders = append(riders, strings.ToLower(strings.TrimSpace(id)))
	}
	return riders, nil
}

// FilterFreshRiders keeps only riderIDs whose ping:{rider_id} key exists,
// preserving the input order via a single MGET round-trip.
func (c *DispatchConsumer) FilterFreshRiders(ctx context.Context, riderIDs []string) ([]string, error) {
	if c == nil || c.client == nil {
		return nil, fmt.Errorf("redis: dispatch consumer client is nil")
	}
	if len(riderIDs) == 0 {
		return nil, nil
	}
	keys := make([]string, len(riderIDs))
	for i, id := range riderIDs {
		keys[i] = PingKey(strings.ToLower(strings.TrimSpace(id)))
	}
	vals, err := c.client.MGet(ctx, keys...).Result()
	if err != nil {
		return nil, fmt.Errorf("redis: mget rider ping keys: %w", err)
	}
	if len(vals) != len(riderIDs) {
		return nil, fmt.Errorf("redis: mget returned %d values for %d rider keys", len(vals), len(riderIDs))
	}
	fresh := make([]string, 0, len(riderIDs))
	for i, v := range vals {
		if v != nil {
			fresh = append(fresh, riderIDs[i])
		}
	}
	return fresh, nil
}

func stringField(values map[string]any, key string) string {
	v, ok := values[key]
	if !ok || v == nil {
		return ""
	}
	if s, ok := v.(string); ok {
		return s
	}
	return fmt.Sprint(v)
}
