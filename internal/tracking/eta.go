package tracking

import (
	"errors"
	"math"

	"github.com/jainprakhar845/tomato/internal/types"
)

const (
	// earthRadiusKm is the mean Earth radius used for great-circle distance.
	earthRadiusKm = 6371.0
	// DefaultETASpeedKmph matches config.DefaultETASpeedKmph (PLAN §14).
	DefaultETASpeedKmph = 20.0
	// PickupBufferSeconds is the fixed pickup dwell time added before
	// PICKED_UP (PLAN §10).
	PickupBufferSeconds = 120
)

// ErrInvalidETAInput is returned when ETA calculation receives invalid
// coordinates or a non-positive/non-finite speed.
var ErrInvalidETAInput = errors.New("invalid ETA input")

// ETAResult holds the computed ETA and remaining route distance.
type ETAResult struct {
	ETASeconds int
	DistanceKm float64
}

// HaversineKm returns the great-circle distance in kilometers between
// (lat1, lng1) and (lat2, lng2).
func HaversineKm(lat1, lng1, lat2, lng2 float64) float64 {
	const degToRad = math.Pi / 180.0
	dLat := (lat2 - lat1) * degToRad
	dLng := (lng2 - lng1) * degToRad
	rLat1 := lat1 * degToRad
	rLat2 := lat2 * degToRad

	sinDLat := math.Sin(dLat / 2)
	sinDLng := math.Sin(dLng / 2)
	a := sinDLat*sinDLat + math.Cos(rLat1)*math.Cos(rLat2)*sinDLng*sinDLng
	if a < 0 {
		a = 0
	} else if a > 1 {
		a = 1
	}
	c := 2 * math.Atan2(math.Sqrt(a), math.Sqrt(1-a))
	return earthRadiusKm * c
}

// CalculateETA computes remaining distance and travel time from the rider's
// position using great-circle distance at speedKmph (PLAN §10):
//
//   - Before pickup (status != PICKED_UP): rider -> restaurant + 2-minute
//     pickup buffer + restaurant -> customer.
//   - After pickup (status == PICKED_UP): rider -> customer.
func CalculateETA(
	riderLat, riderLng float64,
	restLat, restLng float64,
	destLat, destLng float64,
	status types.OrderStatus,
	speedKmph float64,
) (ETAResult, error) {
	if math.IsNaN(speedKmph) || math.IsInf(speedKmph, 0) || speedKmph <= 0 {
		return ETAResult{}, ErrInvalidETAInput
	}
	if !validCoord(riderLat, riderLng) || !validCoord(restLat, restLng) || !validCoord(destLat, destLng) {
		return ETAResult{}, ErrInvalidETAInput
	}

	var distanceKm float64
	bufferSeconds := 0.0
	if status == types.StatusPickedUp {
		distanceKm = HaversineKm(riderLat, riderLng, destLat, destLng)
	} else {
		distanceKm = HaversineKm(riderLat, riderLng, restLat, restLng) +
			HaversineKm(restLat, restLng, destLat, destLng)
		bufferSeconds = PickupBufferSeconds
	}

	travelSeconds := (distanceKm / speedKmph) * 3600.0
	etaSeconds := int(math.Ceil(travelSeconds + bufferSeconds))
	if etaSeconds < 0 {
		etaSeconds = 0
	}
	roundedDist := math.Round(distanceKm*1000) / 1000
	return ETAResult{
		ETASeconds: etaSeconds,
		DistanceKm: roundedDist,
	}, nil
}

func validCoord(lat, lng float64) bool {
	if math.IsNaN(lat) || math.IsInf(lat, 0) || lat < -90 || lat > 90 {
		return false
	}
	if math.IsNaN(lng) || math.IsInf(lng, 0) || lng < -180 || lng > 180 {
		return false
	}
	return true
}
