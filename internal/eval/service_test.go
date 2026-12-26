package eval

import (
	"context"
	"errors"
	"math"
	"testing"
	"time"

	"github.com/jainprakhar845/tomato/internal/auth"
	"github.com/jainprakhar845/tomato/internal/platform/clock"
)

type stubStore struct {
	cityID string
	err    error
	calls  int
	last   SeedBatchParams
}

func (s *stubStore) SeedBatch(_ context.Context, params SeedBatchParams) (SeedBatchResult, error) {
	s.calls++
	s.last = params
	if s.err != nil {
		return SeedBatchResult{}, s.err
	}
	res := SeedBatchResult{
		CityID:        s.cityID,
		RiderIDs:      make([]string, len(params.Riders)),
		RestaurantIDs: make([]string, len(params.Restaurants)),
		CustomerIDs:   make([]string, params.Customers),
	}
	for i := range params.Riders {
		res.RiderIDs[i] = "r-" + string(rune('a'+i))
	}
	for i := range params.Restaurants {
		res.RestaurantIDs[i] = "rest-" + string(rune('a'+i))
	}
	for i := range params.Customers {
		res.CustomerIDs[i] = "cust-" + string(rune('a'+i))
	}
	return res, nil
}

type stubLocationSeeder struct {
	err   error
	pings []struct {
		cityID, riderID string
		lat, lng        float64
		ts              time.Time
	}
}

func (l *stubLocationSeeder) RecordPing(_ context.Context, cityID, riderID string, lat, lng float64, receivedAt time.Time) (bool, error) {
	if l.err != nil {
		return false, l.err
	}
	l.pings = append(l.pings, struct {
		cityID, riderID string
		lat, lng        float64
		ts              time.Time
	}{cityID: cityID, riderID: riderID, lat: lat, lng: lng, ts: receivedAt})
	return false, nil
}

func haversineMeters(a, b Coords) float64 {
	const earthRadiusM = 6371000.0
	lat1 := a.Lat * math.Pi / 180.0
	lat2 := b.Lat * math.Pi / 180.0
	dLat := (b.Lat - a.Lat) * math.Pi / 180.0
	dLng := (b.Lng - a.Lng) * math.Pi / 180.0
	h := math.Sin(dLat/2)*math.Sin(dLat/2) +
		math.Cos(lat1)*math.Cos(lat2)*math.Sin(dLng/2)*math.Sin(dLng/2)
	return 2 * earthRadiusM * math.Asin(math.Sqrt(h))
}

func TestOffsetWithinRadius_StaysWithin500m(t *testing.T) {
	centers := []Coords{
		{Lat: 12.9716, Lng: 77.5946},
		{Lat: 0, Lng: 0},
		{Lat: 51.5074, Lng: -0.1278},
		{Lat: 0, Lng: 179.999},
		{Lat: 89.999, Lng: 10},
		{Lat: -89.999, Lng: -10},
	}
	for _, center := range centers {
		for _, total := range []int{1, 2, 10, 50} {
			for i := 0; i < total; i++ {
				p := offsetWithinRadius(center, i, total, maxRiderOffsetMeters)
				if math.IsNaN(p.Lat) || p.Lat < -90 || p.Lat > 90 {
					t.Fatalf("center=%+v i=%d/%d invalid lat=%v", center, i, total, p.Lat)
				}
				if math.IsNaN(p.Lng) || p.Lng < -180 || p.Lng > 180 {
					t.Fatalf("center=%+v i=%d/%d invalid lng=%v", center, i, total, p.Lng)
				}
				if d := haversineMeters(center, p); d > 500.0 {
					t.Fatalf("center=%+v i=%d/%d distance=%v m > 500 m", center, i, total, d)
				}
			}
		}
	}
}

func TestSeedActors_ValidationErrors(t *testing.T) {
	now := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)
	store := &stubStore{cityID: "city-1"}
	loc := &stubLocationSeeder{}
	svc := NewService(store, auth.NewService("secret", clock.NewFake(now)), loc).WithClock(clock.NewFake(now))

	tests := []struct {
		name  string
		input SeedActorsInput
	}{
		{"negative riders", SeedActorsInput{Riders: -1, Near: Coords{12, 77}, RiderCapacity: 2}},
		{"negative restaurants", SeedActorsInput{Restaurants: -1, Near: Coords{12, 77}, RiderCapacity: 2}},
		{"negative customers", SeedActorsInput{Customers: -1, Near: Coords{12, 77}, RiderCapacity: 2}},
		{"zero capacity", SeedActorsInput{Riders: 1, Near: Coords{12, 77}, RiderCapacity: 0}},
		{"negative capacity", SeedActorsInput{Riders: 1, Near: Coords{12, 77}, RiderCapacity: -3}},
		{"lat too high", SeedActorsInput{Riders: 1, Near: Coords{90.1, 77}, RiderCapacity: 2}},
		{"lat NaN", SeedActorsInput{Riders: 1, Near: Coords{math.NaN(), 77}, RiderCapacity: 2}},
		{"lng too low", SeedActorsInput{Riders: 1, Near: Coords{12, -180.1}, RiderCapacity: 2}},
		{"lng Inf", SeedActorsInput{Riders: 1, Near: Coords{12, math.Inf(1)}, RiderCapacity: 2}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := svc.SeedActors(context.Background(), tc.input); !errors.Is(err, ErrValidation) {
				t.Fatalf("err = %v, want ErrValidation", err)
			}
		})
	}
	if store.calls != 0 || len(loc.pings) != 0 {
		t.Fatalf("invalid inputs hit store (%d calls) or redis (%d pings)", store.calls, len(loc.pings))
	}
}

func TestSeedActors_PropagatesStoreAndRedisErrors(t *testing.T) {
	now := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)
	authn := auth.NewService("secret", clock.NewFake(now))
	valid := SeedActorsInput{Riders: 1, Near: Coords{12.97, 77.59}, RiderCapacity: 2}

	storeErr := errors.New("db down")
	svc := NewService(&stubStore{err: storeErr}, authn, &stubLocationSeeder{}).WithClock(clock.NewFake(now))
	if _, err := svc.SeedActors(context.Background(), valid); !errors.Is(err, storeErr) {
		t.Fatalf("err = %v, want %v", err, storeErr)
	}

	redisErr := errors.New("redis down")
	svc = NewService(&stubStore{cityID: "city-1"}, authn, &stubLocationSeeder{err: redisErr}).WithClock(clock.NewFake(now))
	if _, err := svc.SeedActors(context.Background(), valid); !errors.Is(err, redisErr) {
		t.Fatalf("err = %v, want %v", err, redisErr)
	}
}
