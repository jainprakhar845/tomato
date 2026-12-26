package riders

import (
	"context"
	"errors"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/jainprakhar845/tomato/internal/platform/clock"
)

// recordingLocationStore records every call the service makes to Redis.
type recordingLocationStore struct {
	offline []bool
	err     error

	pings  int
	cities []string
	riders []string

	cleared    []string
	undone     [][2]string
	cleanupErr error
	// cleanupAlive records, at the moment of the cleanup call, whether the
	// cleanup context was already cancelled and whether it had a deadline.
	cleanupAlive    bool
	cleanupDeadline bool
}

func (s *recordingLocationStore) RecordPing(_ context.Context, cityID, riderID string, _, _ float64, _ time.Time) (bool, error) {
	s.pings++
	s.cities = append(s.cities, cityID)
	s.riders = append(s.riders, riderID)
	if s.err != nil {
		return false, s.err
	}
	if len(s.offline) == 0 {
		return false, nil
	}
	offline := s.offline[0]
	s.offline = s.offline[1:]
	return offline, nil
}

func (s *recordingLocationStore) noteCleanup(ctx context.Context) {
	_, s.cleanupDeadline = ctx.Deadline()
	s.cleanupAlive = ctx.Err() == nil
}

func (s *recordingLocationStore) ClearPing(ctx context.Context, riderID string) error {
	s.cleared = append(s.cleared, riderID)
	s.noteCleanup(ctx)
	return s.cleanupErr
}

func (s *recordingLocationStore) UndoPing(ctx context.Context, cityID, riderID string) error {
	s.undone = append(s.undone, [2]string{cityID, riderID})
	s.noteCleanup(ctx)
	return s.cleanupErr
}

type recordingOnlineStore struct {
	err   error
	calls int
	rider string
	city  string
}

func (s *recordingOnlineStore) MarkOnline(_ context.Context, riderID, cityID string) error {
	s.calls++
	s.rider, s.city = riderID, cityID
	return s.err
}

func TestService_RecordLocation_MarksOnlineOnlyAfterMissingPingKey(t *testing.T) {
	locations := &recordingLocationStore{offline: []bool{true, false}}
	store := &recordingOnlineStore{}
	svc := NewService(store, locations).WithClock(clock.NewFake(time.Date(2026, 12, 26, 10, 0, 0, 0, time.UTC)))

	for i := 0; i < 2; i++ {
		if err := svc.RecordLocation(context.Background(), "city-1", "rider-1", 12.97, 77.59); err != nil {
			t.Fatalf("RecordLocation ping %d: %v", i+1, err)
		}
	}
	if locations.pings != 2 {
		t.Fatalf("location calls = %d, want 2", locations.pings)
	}
	if store.calls != 1 {
		t.Fatalf("MarkOnline calls = %d, want 1 for first ping only", store.calls)
	}
	if store.rider != "rider-1" || store.city != "city-1" {
		t.Fatalf("MarkOnline was called for (%s, %s), want (rider-1, city-1)", store.rider, store.city)
	}
	for i := range locations.riders {
		if locations.riders[i] != "rider-1" || locations.cities[i] != "city-1" {
			t.Fatalf("RecordPing %d was called for (%s, %s), want (rider-1, city-1)", i, locations.riders[i], locations.cities[i])
		}
	}
	if len(locations.cleared) != 0 || len(locations.undone) != 0 {
		t.Fatalf("a successful ping was rolled back: cleared=%v undone=%v", locations.cleared, locations.undone)
	}
}

func TestService_RecordLocation_ReturnsLocationStoreFailure(t *testing.T) {
	wantErr := errors.New("redis unavailable")
	locations := &recordingLocationStore{err: wantErr}
	store := &recordingOnlineStore{}
	svc := NewService(store, locations)

	err := svc.RecordLocation(context.Background(), "city-1", "rider-1", 12.97, 77.59)
	if !errors.Is(err, wantErr) {
		t.Fatalf("RecordLocation error = %v, want wrapped Redis error", err)
	}
	if store.calls != 0 {
		t.Fatalf("MarkOnline calls = %d, want 0 after Redis failure", store.calls)
	}
	// The SET inside the Redis transaction may already have run, so the ping
	// key is cleared; the position is not touched.
	if len(locations.cleared) != 1 || locations.cleared[0] != "rider-1" {
		t.Fatalf("ClearPing calls = %v, want [rider-1]", locations.cleared)
	}
	if len(locations.undone) != 0 {
		t.Fatalf("UndoPing calls = %v, want none", locations.undone)
	}
}

func TestService_RecordLocation_ReturnsOnlineStoreFailure(t *testing.T) {
	wantErr := errors.New("postgres unavailable")
	locations := &recordingLocationStore{offline: []bool{true}}
	store := &recordingOnlineStore{err: wantErr}
	svc := NewService(store, locations)

	err := svc.RecordLocation(context.Background(), "city-1", "rider-1", 12.97, 77.59)
	if !errors.Is(err, wantErr) {
		t.Fatalf("RecordLocation error = %v, want wrapped Postgres error", err)
	}
	if store.calls != 1 {
		t.Fatalf("MarkOnline calls = %d, want 1", store.calls)
	}
	if !strings.Contains(err.Error(), "mark rider rider-1 online") {
		t.Fatalf("RecordLocation error = %q, want rider context", err)
	}
	// Without this the ping key would hide the failed transition from every
	// later ping.
	if len(locations.cleared) != 1 || locations.cleared[0] != "rider-1" {
		t.Fatalf("ClearPing calls = %v, want [rider-1]", locations.cleared)
	}
	if len(locations.undone) != 0 {
		t.Fatalf("UndoPing calls = %v, want none for a Postgres error", locations.undone)
	}
}

func TestService_RecordLocation_UnknownRiderUndoesWholePing(t *testing.T) {
	locations := &recordingLocationStore{offline: []bool{true}}
	store := &recordingOnlineStore{err: ErrRiderNotFound}
	svc := NewService(store, locations)

	err := svc.RecordLocation(context.Background(), "city-1", "rider-1", 12.97, 77.59)
	if !errors.Is(err, ErrRiderNotFound) {
		t.Fatalf("RecordLocation error = %v, want ErrRiderNotFound", err)
	}
	// A rider that does not exist in the city must leave no GEO or position
	// entry behind either.
	if len(locations.undone) != 1 || locations.undone[0] != [2]string{"city-1", "rider-1"} {
		t.Fatalf("UndoPing calls = %v, want [(city-1 rider-1)]", locations.undone)
	}
	if len(locations.cleared) != 0 {
		t.Fatalf("ClearPing calls = %v, want none when the whole ping is undone", locations.cleared)
	}
}

// A cancelled request is a common reason for the online transition to fail;
// the cleanup must still run, on a context of its own.
func TestService_RecordLocation_CleanupOutlivesCancelledRequest(t *testing.T) {
	locations := &recordingLocationStore{offline: []bool{true}}
	store := &recordingOnlineStore{err: errors.New("context canceled")}
	svc := NewService(store, locations)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := svc.RecordLocation(ctx, "city-1", "rider-1", 12.97, 77.59); err == nil {
		t.Fatal("RecordLocation error = nil, want the MarkOnline error")
	}
	if len(locations.cleared) != 1 {
		t.Fatalf("ClearPing calls = %v, want one", locations.cleared)
	}
	if !locations.cleanupAlive {
		t.Fatal("the cleanup ran on an already cancelled context")
	}
	if !locations.cleanupDeadline {
		t.Fatal("the cleanup context has no deadline")
	}
}

func TestService_RecordLocation_ReportsCleanupFailure(t *testing.T) {
	wantErr := errors.New("postgres unavailable")
	locations := &recordingLocationStore{offline: []bool{true}, cleanupErr: errors.New("redis down")}
	store := &recordingOnlineStore{err: wantErr}
	svc := NewService(store, locations)

	err := svc.RecordLocation(context.Background(), "city-1", "rider-1", 12.97, 77.59)
	if !errors.Is(err, wantErr) {
		t.Fatalf("RecordLocation error = %v, want the wrapped Postgres error", err)
	}
	if !strings.Contains(err.Error(), "redis down") {
		t.Fatalf("RecordLocation error = %q, want it to report the failed cleanup", err)
	}
}

func TestService_RecordLocation_ValidatesInput(t *testing.T) {
	cases := []struct {
		name            string
		cityID, riderID string
		lat, lng        float64
	}{
		{name: "empty city", cityID: "", riderID: "rider-1", lat: 12, lng: 77},
		{name: "blank city", cityID: "  ", riderID: "rider-1", lat: 12, lng: 77},
		{name: "empty rider", cityID: "city-1", riderID: "", lat: 12, lng: 77},
		{name: "lat too high", cityID: "city-1", riderID: "rider-1", lat: 90.1, lng: 77},
		{name: "lat too low", cityID: "city-1", riderID: "rider-1", lat: -90.1, lng: 77},
		{name: "lat NaN", cityID: "city-1", riderID: "rider-1", lat: math.NaN(), lng: 77},
		{name: "lng too high", cityID: "city-1", riderID: "rider-1", lat: 12, lng: 180.1},
		{name: "lng infinite", cityID: "city-1", riderID: "rider-1", lat: 12, lng: math.Inf(-1)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			locations := &recordingLocationStore{offline: []bool{true}}
			store := &recordingOnlineStore{}
			err := NewService(store, locations).RecordLocation(context.Background(), tc.cityID, tc.riderID, tc.lat, tc.lng)
			if !errors.Is(err, ErrValidation) {
				t.Fatalf("RecordLocation error = %v, want ErrValidation", err)
			}
			if locations.pings != 0 || store.calls != 0 {
				t.Fatalf("stores were reached for invalid input: pings=%d markOnline=%d", locations.pings, store.calls)
			}
		})
	}
}

func TestService_RecordLocation_RequiresDependencies(t *testing.T) {
	if err := (*Service)(nil).RecordLocation(context.Background(), "city-1", "rider-1", 12, 77); err == nil {
		t.Fatal("nil service RecordLocation error = nil, want error")
	}
	if err := NewService(nil, &recordingLocationStore{}).RecordLocation(context.Background(), "city-1", "rider-1", 12, 77); err == nil {
		t.Fatal("service without online store RecordLocation error = nil, want error")
	}
	if err := NewService(&recordingOnlineStore{}, nil).RecordLocation(context.Background(), "city-1", "rider-1", 12, 77); err == nil {
		t.Fatal("service without location store RecordLocation error = nil, want error")
	}
}
