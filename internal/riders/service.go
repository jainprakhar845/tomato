package riders

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/jainprakhar845/tomato/internal/platform/clock"
)

// ErrValidation is returned when a location ping names no city or rider, or
// carries a coordinate outside its valid range.
var ErrValidation = errors.New("invalid rider location input")

// compensationTimeout bounds the best-effort Redis cleanup that follows a ping
// whose online transition did not happen.
const compensationTimeout = 2 * time.Second

type onlineStore interface {
	MarkOnline(ctx context.Context, riderID, cityID string) error
}

type locationStore interface {
	RecordPing(ctx context.Context, cityID, riderID string, lat, lng float64, receivedAt time.Time) (bool, error)
	// ClearPing removes ping:{rider_id} so the next ping retries the online
	// transition. The rider's position is kept.
	ClearPing(ctx context.Context, riderID string) error
	// UndoPing removes every key a ping wrote (GEO membership, position, ping).
	UndoPing(ctx context.Context, cityID, riderID string) error
}

// Service records rider location pings.
type Service struct {
	store     onlineStore
	locations locationStore
	clock     clock.Clock
}

// NewService returns a Service backed by store and locations.
func NewService(store onlineStore, locations locationStore) *Service {
	return &Service{store: store, locations: locations, clock: clock.System{}}
}

// WithClock configures the clock used to timestamp received pings.
func (s *Service) WithClock(clk clock.Clock) *Service {
	if clk != nil {
		s.clock = clk
	}
	return s
}

// RecordLocation stores the latest location and marks the rider online only
// when Redis reports that no ping key existed before this ping.
//
// Redis is written first and Postgres second, so a failure in between must not
// leave the ping key behind: it would make every later ping look like steady
// state and the rider would stay offline in Postgres for as long as they kept
// pinging. Whenever the online transition does not happen, the ping key is
// removed again (best effort) so that the next ping retries it.
func (s *Service) RecordLocation(ctx context.Context, cityID, riderID string, lat, lng float64) error {
	if s == nil || s.store == nil || s.locations == nil {
		return fmt.Errorf("riders: location service dependencies are not configured")
	}
	if err := validateLocationInput(cityID, riderID, lat, lng); err != nil {
		return err
	}
	wasOffline, err := s.locations.RecordPing(ctx, cityID, riderID, lat, lng, s.clock.Now())
	if err != nil {
		// The Redis transaction may have run its SET before another command
		// failed, so the ping key is cleared as well.
		err = fmt.Errorf("riders: record ping for rider %s: %w", riderID, err)
		return s.compensate(ctx, cityID, riderID, err, false)
	}
	if !wasOffline {
		return nil
	}
	if err := s.store.MarkOnline(ctx, riderID, cityID); err != nil {
		err = fmt.Errorf("riders: mark rider %s online after ping: %w", riderID, err)
		return s.compensate(ctx, cityID, riderID, err, errors.Is(err, ErrRiderNotFound))
	}
	return nil
}

// compensate removes the Redis side of a failed ping and returns cause, with
// the cleanup failure appended when the cleanup itself fails. The position is
// removed too only when the rider does not exist in the token's city.
//
// The cleanup runs on a context that outlives the request: a cancelled request
// is a common reason for the online transition to fail, and the cleanup must
// still run then.
func (s *Service) compensate(ctx context.Context, cityID, riderID string, cause error, undoAll bool) error {
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), compensationTimeout)
	defer cancel()

	var err error
	if undoAll {
		err = s.locations.UndoPing(cleanupCtx, cityID, riderID)
	} else {
		err = s.locations.ClearPing(cleanupCtx, riderID)
	}
	if err != nil {
		return fmt.Errorf("%w; removing the ping's Redis keys also failed: %v", cause, err)
	}
	return cause
}

func validateLocationInput(cityID, riderID string, lat, lng float64) error {
	if strings.TrimSpace(cityID) == "" {
		return fmt.Errorf("%w: city_id is required", ErrValidation)
	}
	if strings.TrimSpace(riderID) == "" {
		return fmt.Errorf("%w: rider_id is required", ErrValidation)
	}
	if math.IsNaN(lat) || math.IsInf(lat, 0) || lat < -90 || lat > 90 {
		return fmt.Errorf("%w: lat must be a finite number in [-90, 90]", ErrValidation)
	}
	if math.IsNaN(lng) || math.IsInf(lng, 0) || lng < -180 || lng > 180 {
		return fmt.Errorf("%w: lng must be a finite number in [-180, 180]", ErrValidation)
	}
	return nil
}
