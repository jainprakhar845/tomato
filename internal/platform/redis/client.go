// Package redis provides the go-redis client and the Redis key builders
// defined in PLAN §6.
package redis

import (
	"context"
	"fmt"
	"time"

	goredis "github.com/redis/go-redis/v9"
)

// ConnectTimeout bounds the ping that verifies Redis is reachable.
const ConnectTimeout = 5 * time.Second

// NewClient constructs a lazy go-redis client for addr. Connections are
// opened on first use; the client does not verify that Redis is reachable.
// Use Open when reachability must be checked.
func NewClient(addr string) *goredis.Client {
	return goredis.NewClient(&goredis.Options{Addr: addr})
}

// Open constructs a client for addr and verifies that Redis is reachable
// with a bounded ping, so a process can refuse to start without Redis. On
// failure the client is closed and the error names the address.
func Open(ctx context.Context, addr string) (*goredis.Client, error) {
	client := NewClient(addr)
	pingCtx, cancel := context.WithTimeout(ctx, ConnectTimeout)
	defer cancel()
	if err := client.Ping(pingCtx).Err(); err != nil {
		_ = client.Close()
		return nil, fmt.Errorf("redis: ping %s: %w", addr, err)
	}
	return client, nil
}
