package tracking

import (
	"errors"
	"math"
	"testing"

	"github.com/jainprakhar845/tomato/internal/types"
)

func TestHaversineKm_KnownDistance(t *testing.T) {
	// One degree of latitude along a meridian is ~111.195 km.
	d := HaversineKm(0, 77.5, 1, 77.5)
	if math.Abs(d-111.1949) > 0.2 {
		t.Fatalf("1 deg lat distance = %v km, want ~111.195 km", d)
	}
	if zero := HaversineKm(12.9716, 77.5946, 12.9716, 77.5946); zero != 0 {
		t.Fatalf("identical point distance = %v, want 0", zero)
	}
}

func TestCalculateETA_PreAndPostPickup(t *testing.T) {
	// Rider at (0,0), restaurant at (0, 0.01) ~1.112 km, customer at (0, 0.03) ~2.224 km from restaurant.
	restLat, restLng := 0.0, 0.01
	destLat, destLng := 0.0, 0.03
	speed := 20.0

	pre, err := CalculateETA(0, 0, restLat, restLng, destLat, destLng, types.StatusReady, speed)
	if err != nil {
		t.Fatalf("pre-pickup CalculateETA: %v", err)
	}
	wantPreDist := HaversineKm(0, 0, restLat, restLng) + HaversineKm(restLat, restLng, destLat, destLng)
	wantPreSecs := int(math.Ceil((wantPreDist/speed)*3600.0 + PickupBufferSeconds))
	if pre.ETASeconds != wantPreSecs {
		t.Fatalf("pre-pickup ETASeconds = %d, want %d", pre.ETASeconds, wantPreSecs)
	}
	if math.Abs(pre.DistanceKm-wantPreDist) > 0.002 {
		t.Fatalf("pre-pickup DistanceKm = %v, want ~%v", pre.DistanceKm, wantPreDist)
	}

	post, err := CalculateETA(0, 0, restLat, restLng, destLat, destLng, types.StatusPickedUp, speed)
	if err != nil {
		t.Fatalf("post-pickup CalculateETA: %v", err)
	}
	wantPostDist := HaversineKm(0, 0, destLat, destLng)
	wantPostSecs := int(math.Ceil((wantPostDist / speed) * 3600.0))
	if post.ETASeconds != wantPostSecs {
		t.Fatalf("post-pickup ETASeconds = %d, want %d", post.ETASeconds, wantPostSecs)
	}
	if pre.ETASeconds-post.ETASeconds != PickupBufferSeconds {
		t.Fatalf("expected collinear pre-post difference to equal pickup buffer %ds, got %ds",
			PickupBufferSeconds, pre.ETASeconds-post.ETASeconds)
	}
}

func TestCalculateETA_ZeroDistance(t *testing.T) {
	pre, err := CalculateETA(12.97, 77.59, 12.97, 77.59, 12.97, 77.59, types.StatusReady, 20)
	if err != nil {
		t.Fatalf("pre-pickup zero distance: %v", err)
	}
	if pre.ETASeconds != PickupBufferSeconds || pre.DistanceKm != 0 {
		t.Fatalf("pre-pickup zero distance = %+v, want (%d, 0)", pre, PickupBufferSeconds)
	}

	post, err := CalculateETA(12.97, 77.59, 12.97, 77.59, 12.97, 77.59, types.StatusPickedUp, 20)
	if err != nil {
		t.Fatalf("post-pickup zero distance: %v", err)
	}
	if post.ETASeconds != 0 || post.DistanceKm != 0 {
		t.Fatalf("post-pickup zero distance = %+v, want (0, 0)", post)
	}
}

func TestCalculateETA_InvalidInputs(t *testing.T) {
	cases := []struct {
		name                               string
		rLat, rLng, sLat, sLng, dLat, dLng float64
		speed                              float64
	}{
		{"zero speed", 0, 0, 0, 0, 0, 0, 0},
		{"negative speed", 0, 0, 0, 0, 0, 0, -10},
		{"nan speed", 0, 0, 0, 0, 0, 0, math.NaN()},
		{"inf speed", 0, 0, 0, 0, 0, 0, math.Inf(1)},
		{"rider lat > 90", 91, 0, 0, 0, 0, 0, 20},
		{"rider lng < -180", 0, -181, 0, 0, 0, 0, 20},
		{"rest lat nan", 0, 0, math.NaN(), 0, 0, 0, 20},
		{"dest lng inf", 0, 0, 0, 0, 0, math.Inf(-1), 20},
	}
	for _, tc := range cases {
		if _, err := CalculateETA(tc.rLat, tc.rLng, tc.sLat, tc.sLng, tc.dLat, tc.dLng, types.StatusReady, tc.speed); !errors.Is(err, ErrInvalidETAInput) {
			t.Errorf("%s: err = %v, want ErrInvalidETAInput", tc.name, err)
		}
	}
}
