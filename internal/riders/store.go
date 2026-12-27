package riders

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"
)

// ErrRiderNotFound is returned when no rider with the given id belongs to the
// given city: the token's subject is not a rider of the token's city.
var ErrRiderNotFound = errors.New("rider not found in city")

// Store is the Postgres store for riders.
type Store struct {
	pool *pgxpool.Pool
}

// NewStore returns a Store backed by pool.
func NewStore(pool *pgxpool.Pool) *Store {
	return &Store{pool: pool}
}

// MarkOnline records that riderID, who must belong to cityID, is online.
//
// The statement has no is_online = false guard on purpose (PLAN §8.7). It runs
// only when Redis reported that the rider's ping key was missing, and
// online_epoch must advance on every run so that the offline sweep's
// compare-and-set fails whenever a ping is newer than the sweep's read. A row
// count other than one means the rider does not exist in cityID.
func (s *Store) MarkOnline(ctx context.Context, riderID, cityID string) error {
	if s == nil || s.pool == nil {
		return errors.New("riders: store is not configured")
	}
	var updated int
	if err := s.pool.QueryRow(ctx, `
WITH updated AS (
  UPDATE riders
  SET is_online = true, online_epoch = online_epoch + 1
  WHERE id = $1 AND city_id = $2
  RETURNING id
), cleared AS (
  DELETE FROM rider_geo_cleanup
  WHERE rider_id IN (SELECT id FROM updated)
)
SELECT count(*) FROM updated`, riderID, cityID).Scan(&updated); err != nil {
		return fmt.Errorf("riders: mark rider %s online: %w", riderID, err)
	}
	if updated != 1 {
		return fmt.Errorf("%w: rider %s in city %s", ErrRiderNotFound, riderID, cityID)
	}
	return nil
}
