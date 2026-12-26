package eval

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/jainprakhar845/tomato/internal/auth"
	"github.com/jainprakhar845/tomato/internal/platform/clock"
)

// DefaultRiderCapacity is used when POST /api/eval/actors omits rider_capacity.
const DefaultRiderCapacity = 2

// maxRiderOffsetMeters keeps seeded riders comfortably within the 500 m radius
// around near specified by PLAN §7 #10 / A9, leaving headroom for floating-point
// rounding and spherical-distance differences.
const maxRiderOffsetMeters = 400.0

// metersPerDegreeLat approximates one degree of latitude on Earth.
const metersPerDegreeLat = 111320.0

// goldenAngleRadians spreads deterministic rider positions evenly around near.
const goldenAngleRadians = 2.399963229728653

// ErrValidation is returned when seed parameters are invalid.
var ErrValidation = errors.New("invalid eval actors input")

// Coords represents a latitude/longitude pair.
type Coords struct {
	Lat float64
	Lng float64
}

// SeedActorsInput is the validated service input for creating eval actors.
type SeedActorsInput struct {
	Riders        int
	Restaurants   int
	Customers     int
	Near          Coords
	RiderCapacity int
}

// RiderActor is one seeded rider and its JWT.
type RiderActor struct {
	ID       string
	Token    string
	Capacity int
}

// Actor is one seeded restaurant or customer and its JWT.
type Actor struct {
	ID    string
	Token string
}

// SeedActorsResult holds all created actors and their tokens.
type SeedActorsResult struct {
	CityID      string
	Riders      []RiderActor
	Restaurants []Actor
	Customers   []Actor
}

// AdminTokenResult holds the fixed admin subject ID and a freshly minted JWT.
type AdminTokenResult struct {
	ID    string
	Token string
}

type evalStore interface {
	SeedBatch(ctx context.Context, params SeedBatchParams) (SeedBatchResult, error)
}

type tokenIssuer interface {
	Issue(sub string, role auth.Role, city string, exp time.Time) (string, error)
}

type locationSeeder interface {
	RecordPing(ctx context.Context, cityID, riderID string, lat, lng float64, receivedAt time.Time) (bool, error)
}

// Service seeds eval actors and mints JWTs for them and for the fixed admin.
//
// OUT-OF-BRIEF: A9 (eval actor seeding), A13 (admin JWT minting).
type Service struct {
	store     evalStore
	issuer    tokenIssuer
	locations locationSeeder
	clock     clock.Clock
}

// NewService returns a Service backed by store, issuer, and locations.
func NewService(store evalStore, issuer tokenIssuer, locations locationSeeder) *Service {
	return &Service{
		store:     store,
		issuer:    issuer,
		locations: locations,
		clock:     clock.System{},
	}
}

// WithClock configures the clock used for JWT expiry and initial rider ping
// timestamps. A nil clock keeps the current clock.
func (s *Service) WithClock(clk clock.Clock) *Service {
	if clk != nil {
		s.clock = clk
	}
	return s
}

// SeedActors creates the requested actors in the shared eval city, registers
// each rider's initial Redis location/presence within 500 m of input.Near, and
// issues 24 h JWTs for every created actor.
//
// OUT-OF-BRIEF: A9 (shared eval city, 500 m rider scatter, 60 s presence).
func (s *Service) SeedActors(ctx context.Context, input SeedActorsInput) (SeedActorsResult, error) {
	if s == nil || s.store == nil || s.issuer == nil || s.locations == nil {
		return SeedActorsResult{}, errors.New("eval: service dependencies are not configured")
	}
	if err := validateSeedInput(input); err != nil {
		return SeedActorsResult{}, err
	}

	riderCoords := make([]Coords, input.Riders)
	for i := 0; i < input.Riders; i++ {
		riderCoords[i] = offsetWithinRadius(input.Near, i, input.Riders, maxRiderOffsetMeters)
	}
	restaurantCoords := make([]Coords, input.Restaurants)
	for i := 0; i < input.Restaurants; i++ {
		restaurantCoords[i] = input.Near
	}

	batch, err := s.store.SeedBatch(ctx, SeedBatchParams{
		CityName:      EvalCityName,
		RiderCapacity: input.RiderCapacity,
		Riders:        riderCoords,
		Restaurants:   restaurantCoords,
		Customers:     input.Customers,
	})
	if err != nil {
		return SeedActorsResult{}, err
	}

	now := s.clock.Now().UTC()
	exp := now.Add(auth.ActorTokenTTL)

	result := SeedActorsResult{
		CityID:      batch.CityID,
		Riders:      make([]RiderActor, 0, len(batch.RiderIDs)),
		Restaurants: make([]Actor, 0, len(batch.RestaurantIDs)),
		Customers:   make([]Actor, 0, len(batch.CustomerIDs)),
	}

	for i, id := range batch.RiderIDs {
		pos := riderCoords[i]
		if _, err := s.locations.RecordPing(ctx, batch.CityID, id, pos.Lat, pos.Lng, now); err != nil {
			return SeedActorsResult{}, fmt.Errorf("eval: seed rider %s location: %w", id, err)
		}
		tok, err := s.issuer.Issue(id, auth.RoleRider, batch.CityID, exp)
		if err != nil {
			return SeedActorsResult{}, fmt.Errorf("eval: issue rider %s token: %w", id, err)
		}
		result.Riders = append(result.Riders, RiderActor{
			ID:       id,
			Token:    tok,
			Capacity: input.RiderCapacity,
		})
	}

	for _, id := range batch.RestaurantIDs {
		tok, err := s.issuer.Issue(id, auth.RoleRestaurant, batch.CityID, exp)
		if err != nil {
			return SeedActorsResult{}, fmt.Errorf("eval: issue restaurant %s token: %w", id, err)
		}
		result.Restaurants = append(result.Restaurants, Actor{ID: id, Token: tok})
	}

	for _, id := range batch.CustomerIDs {
		tok, err := s.issuer.Issue(id, auth.RoleCustomer, batch.CityID, exp)
		if err != nil {
			return SeedActorsResult{}, fmt.Errorf("eval: issue customer %s token: %w", id, err)
		}
		result.Customers = append(result.Customers, Actor{ID: id, Token: tok})
	}

	return result, nil
}

// IssueAdminToken mints a fresh 48 h admin JWT for the fixed AdminSubjectID.
//
// OUT-OF-BRIEF: A13 (single fixed admin identity via eval route).
func (s *Service) IssueAdminToken() (AdminTokenResult, error) {
	if s == nil || s.issuer == nil {
		return AdminTokenResult{}, errors.New("eval: token issuer is not configured")
	}
	exp := s.clock.Now().UTC().Add(auth.AdminTokenTTL)
	tok, err := s.issuer.Issue(auth.AdminSubjectID, auth.RoleAdmin, "", exp)
	if err != nil {
		return AdminTokenResult{}, fmt.Errorf("eval: issue admin token: %w", err)
	}
	return AdminTokenResult{
		ID:    auth.AdminSubjectID,
		Token: tok,
	}, nil
}

func validateSeedInput(input SeedActorsInput) error {
	if input.Riders < 0 {
		return fmt.Errorf("%w: riders must be non-negative", ErrValidation)
	}
	if input.Restaurants < 0 {
		return fmt.Errorf("%w: restaurants must be non-negative", ErrValidation)
	}
	if input.Customers < 0 {
		return fmt.Errorf("%w: customers must be non-negative", ErrValidation)
	}
	if input.RiderCapacity <= 0 {
		return fmt.Errorf("%w: rider_capacity must be positive", ErrValidation)
	}
	if math.IsNaN(input.Near.Lat) || math.IsInf(input.Near.Lat, 0) || input.Near.Lat < -90 || input.Near.Lat > 90 {
		return fmt.Errorf("%w: near.lat must be a finite number in [-90, 90]", ErrValidation)
	}
	if math.IsNaN(input.Near.Lng) || math.IsInf(input.Near.Lng, 0) || input.Near.Lng < -180 || input.Near.Lng > 180 {
		return fmt.Errorf("%w: near.lng must be a finite number in [-180, 180]", ErrValidation)
	}
	return nil
}

// offsetWithinRadius places index i deterministically within maxMeters of
// center. At extreme latitudes (within ~0.1 deg of a pole) it returns center
// directly so distance stays well under maxMeters and longitude stays valid.
func offsetWithinRadius(center Coords, i, total int, maxMeters float64) Coords {
	if total <= 1 {
		return center
	}
	cosLat := math.Cos(center.Lat * math.Pi / 180.0)
	if math.Abs(cosLat) < 1e-3 {
		return center
	}
	frac := math.Sqrt(float64(i+1) / float64(total))
	r := maxMeters * frac
	theta := float64(i) * goldenAngleRadians

	dLat := (r * math.Sin(theta)) / metersPerDegreeLat
	dLng := (r * math.Cos(theta)) / (metersPerDegreeLat * cosLat)

	lat := center.Lat + dLat
	lng := center.Lng + dLng
	if lat > 90 {
		lat = 90
	} else if lat < -90 {
		lat = -90
	}
	for lng > 180 {
		lng -= 360
	}
	for lng < -180 {
		lng += 360
	}
	return Coords{Lat: lat, Lng: lng}
}
