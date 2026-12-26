package redis

import (
	"context"
	"fmt"
	"strings"

	goredis "github.com/redis/go-redis/v9"
)

// DispatchEnqueuer publishes READY-order dispatch jobs to the global
// DispatchReadyStream. The stream is a wake-up signal; Postgres dispatch_state
// and the reconciler (T26) are the durability guarantee.
type DispatchEnqueuer struct {
	client *goredis.Client
}

// NewDispatchEnqueuer returns a DispatchEnqueuer backed by client.
func NewDispatchEnqueuer(client *goredis.Client) *DispatchEnqueuer {
	return &DispatchEnqueuer{client: client}
}

// EnqueueReady appends one {order_id, city_id} job to dispatch:ready.
// It never runs dispatch logic or selects a rider.
func (e *DispatchEnqueuer) EnqueueReady(ctx context.Context, orderID, cityID string) error {
	if e == nil || e.client == nil {
		return fmt.Errorf("redis: dispatch enqueuer client is nil")
	}
	if strings.TrimSpace(orderID) == "" || strings.TrimSpace(cityID) == "" {
		return fmt.Errorf("redis: order_id and city_id are required to enqueue dispatch job")
	}
	if err := e.client.XAdd(ctx, &goredis.XAddArgs{
		Stream: DispatchReadyStream,
		Values: map[string]any{
			"order_id": orderID,
			"city_id":  cityID,
		},
	}).Err(); err != nil {
		return fmt.Errorf("redis: xadd %s for order %s: %w", DispatchReadyStream, orderID, err)
	}
	return nil
}
