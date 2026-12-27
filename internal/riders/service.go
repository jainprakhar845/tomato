package riders

import (
	"context"
	"errors"
	"fmt"
	"log"
	"math"
	"strings"
	"time"

	"github.com/jainprakhar845/tomato/internal/platform/clock"
	"github.com/jainprakhar845/tomato/internal/tracking"
	"github.com/jainprakhar845/tomato/internal/types"
)

// ErrValidation is returned when a location ping names no city or rider, or
// carries a coordinate outside its valid range.
var ErrValidation = errors.New("invalid rider location input")

// compensationTimeout bounds the best-effort Redis cleanup that follows a ping
// whose online transition did not happen.
const compensationTimeout = 2 * time.Second

// trackingPublishTimeout bounds the best-effort Redis reads and pub/sub
// publishes performed after a location ping succeeds.
const trackingPublishTimeout = 2 * time.Second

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

type trackingReader interface {
	ListRiderOrdersWithGeo(ctx context.Context, riderID string) ([]tracking.RiderOrderGeo, error)
}

// Service records rider location pings and publishes live location/ETA events
// to orders the rider is serving using Redis only (PLAN §6, §10).
type Service struct {
	store        onlineStore
	locations    locationStore
	tracking     trackingReader
	publisher    tracking.Publisher
	etaSpeedKmph float64
	clock        clock.Clock
}

// NewService returns a Service backed by store and locations.
func NewService(store onlineStore, locations locationStore) *Service {
	return &Service{
		store:        store,
		locations:    locations,
		etaSpeedKmph: tracking.DefaultETASpeedKmph,
		clock:        clock.System{},
	}
}

// WithClock configures the clock used to timestamp received pings.
func (s *Service) WithClock(clk clock.Clock) *Service {
	if clk != nil {
		s.clock = clk
	}
	return s
}

// WithTracking configures the Redis tracking reader used to look up
// orders_of:rider:{rider_id} and ordergeo:{order_id} without touching Postgres.
func (s *Service) WithTracking(r trackingReader) *Service {
	s.tracking = r
	return s
}

// WithPublisher configures the tracking event publisher for location and eta
// events.
func (s *Service) WithPublisher(p tracking.Publisher) *Service {
	s.publisher = p
	return s
}

// WithETASpeed configures ETA_SPEED_KMPH. Non-positive or non-finite values
// keep the current speed.
func (s *Service) WithETASpeed(speedKmph float64) *Service {
	if !math.IsNaN(speedKmph) && !math.IsInf(speedKmph, 0) && speedKmph > 0 {
		s.etaSpeedKmph = speedKmph
	}
	return s
}

// RecordLocation stores the latest location, marks the rider online only when
// Redis reports that no ping key existed before this ping, and publishes live
// location (and ETA when ordergeo: exists) events for every order in
// orders_of:rider:{rider_id} without reading Postgres.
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
	receivedAt := s.clock.Now()
	wasOffline, err := s.locations.RecordPing(ctx, cityID, riderID, lat, lng, receivedAt)
	if err != nil {
		// The Redis transaction may have run its SET before another command
		// failed, so the ping key is cleared as well.
		err = fmt.Errorf("riders: record ping for rider %s: %w", riderID, err)
		return s.compensate(ctx, cityID, riderID, err, false)
	}
	if wasOffline {
		if err := s.store.MarkOnline(ctx, riderID, cityID); err != nil {
			err = fmt.Errorf("riders: mark rider %s online after ping: %w", riderID, err)
			return s.compensate(ctx, cityID, riderID, err, errors.Is(err, ErrRiderNotFound))
		}
	}
	s.publishTracking(ctx, riderID, lat, lng, receivedAt.UnixMilli())
	return nil
}

// publishTracking emits real location and (when ordergeo: is present) ETA
// events for each order the rider is serving. Errors are logged only so a
// pub/sub blip never fails or rolls back an accepted ping.
func (s *Service) publishTracking(ctx context.Context, riderID string, lat, lng float64, tsMillis int64) {
	if s.tracking == nil || s.publisher == nil {
		return
	}
	pubCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), trackingPublishTimeout)
	defer cancel()

	orders, err := s.tracking.ListRiderOrdersWithGeo(pubCtx, riderID)
	if err != nil {
		log.Printf("riders: list tracking orders for rider %s: %v", riderID, err)
		return
	}
	if len(orders) == 0 {
		return
	}

	speed := s.etaSpeedKmph
	if speed <= 0 {
		speed = tracking.DefaultETASpeedKmph
	}

	for _, item := range orders {
		locEv, err := tracking.NewLocationEvent(tracking.LocationPayload{
			OrderID: item.OrderID,
			RiderID: riderID,
			Lat:     lat,
			Lng:     lng,
			TS:      tsMillis,
		})
		if err != nil {
			log.Printf("riders: build location event for order %s: %v", item.OrderID, err)
			continue
		}
		if err := s.publisher.PublishEvent(pubCtx, item.OrderID, locEv); err != nil {
			log.Printf("riders: publish location for order %s: %v", item.OrderID, err)
			continue
		}
		if !item.HasGeo {
			continue
		}
		eta, err := tracking.CalculateETA(
			lat, lng,
			item.Geo.RestLat, item.Geo.RestLng,
			item.Geo.DestLat, item.Geo.DestLng,
			types.OrderStatus(item.Geo.Status),
			speed,
		)
		if err != nil {
			log.Printf("riders: calculate eta for order %s: %v", item.OrderID, err)
			continue
		}
		etaEv, err := tracking.NewETAEvent(tracking.ETAPayload{
			OrderID:    item.OrderID,
			ETASeconds: eta.ETASeconds,
			DistanceKm: eta.DistanceKm,
			TS:         tsMillis,
		})
		if err != nil {
			log.Printf("riders: build eta event for order %s: %v", item.OrderID, err)
			continue
		}
		if err := s.publisher.PublishEvent(pubCtx, item.OrderID, etaEv); err != nil {
			log.Printf("riders: publish eta for order %s: %v", item.OrderID, err)
		}
	}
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
