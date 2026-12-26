// Package eval implements the test-hook actor and admin seeding service
// backing POST /api/eval/actors and POST /api/eval/admin (PLAN §7 #10, #13).
// It contains no HTTP types.
//
// OUT-OF-BRIEF: A9 (shared eval city and seeded riders), A13 (admin JWT minting).
package eval

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/jainprakhar845/tomato/internal/platform/postgres"
)

// EvalCityName is the unique name of the single shared city used by eval
// actors (PLAN §7 #10, A9).
const EvalCityName = "eval"

// placeholderRiderPhone is seeded onto eval riders so support tools have a
// non-null phone value (A5, A9).
const placeholderRiderPhone = "+15550000000"

// SeedBatchParams describes the actors to insert into the shared eval city.
type SeedBatchParams struct {
	CityName      string
	RiderCapacity int
	Riders        []Coords
	Restaurants   []Coords
	Customers     int
}

// SeedBatchResult holds the shared city ID and the inserted actor IDs.
type SeedBatchResult struct {
	CityID        string
	RiderIDs      []string
	RestaurantIDs []string
	CustomerIDs   []string
}

// Store persists eval actors in Postgres.
type Store struct {
	pool *pgxpool.Pool
}

// NewStore returns a Store backed by pool.
func NewStore(pool *pgxpool.Pool) *Store {
	return &Store{pool: pool}
}

// SeedBatch ensures the shared eval city exists and inserts all requested
// riders, restaurants, and customers inside one transaction. Riders are marked
// online with online_epoch = 1 so their initial Redis ping key matches the
// database state without requiring a second transition write.
func (s *Store) SeedBatch(ctx context.Context, params SeedBatchParams) (SeedBatchResult, error) {
	if s == nil || s.pool == nil {
		return SeedBatchResult{}, fmt.Errorf("eval: store is not configured")
	}

	var result SeedBatchResult
	result.RiderIDs = make([]string, 0, len(params.Riders))
	result.RestaurantIDs = make([]string, 0, len(params.Restaurants))
	result.CustomerIDs = make([]string, 0, params.Customers)

	err := postgres.RunInTx(ctx, s.pool, func(tx pgx.Tx) error {
		var cityID string
		if err := tx.QueryRow(ctx, `
INSERT INTO cities (name)
VALUES ($1)
ON CONFLICT (name) DO UPDATE SET name = EXCLUDED.name
RETURNING id`, params.CityName).Scan(&cityID); err != nil {
			return fmt.Errorf("eval: upsert city %q: %w", params.CityName, err)
		}
		result.CityID = cityID

		for i := range params.Riders {
			var id string
			if err := tx.QueryRow(ctx, `
INSERT INTO riders (city_id, capacity, is_online, online_epoch, phone)
VALUES ($1, $2, true, 1, $3)
RETURNING id`, cityID, params.RiderCapacity, placeholderRiderPhone).Scan(&id); err != nil {
				return fmt.Errorf("eval: insert rider %d: %w", i, err)
			}
			result.RiderIDs = append(result.RiderIDs, id)
		}

		for i, c := range params.Restaurants {
			name := fmt.Sprintf("eval-restaurant-%d", i+1)
			var id string
			if err := tx.QueryRow(ctx, `
INSERT INTO restaurants (city_id, name, lat, lng)
VALUES ($1, $2, $3, $4)
RETURNING id`, cityID, name, c.Lat, c.Lng).Scan(&id); err != nil {
				return fmt.Errorf("eval: insert restaurant %d: %w", i, err)
			}
			result.RestaurantIDs = append(result.RestaurantIDs, id)
		}

		for i := 0; i < params.Customers; i++ {
			name := fmt.Sprintf("eval-customer-%d", i+1)
			var id string
			if err := tx.QueryRow(ctx, `
INSERT INTO customers (city_id, name)
VALUES ($1, $2)
RETURNING id`, cityID, name).Scan(&id); err != nil {
				return fmt.Errorf("eval: insert customer %d: %w", i, err)
			}
			result.CustomerIDs = append(result.CustomerIDs, id)
		}

		return nil
	})
	if err != nil {
		return SeedBatchResult{}, err
	}
	return result, nil
}
