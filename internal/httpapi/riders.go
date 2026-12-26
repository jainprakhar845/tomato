package httpapi

import (
	"errors"
	"log"
	"math"
	"net/http"
	"strings"

	"github.com/jainprakhar845/tomato/internal/auth"
	"github.com/jainprakhar845/tomato/internal/riders"
)

const maxRiderLocationBodyBytes = 1 << 20

type riderLocationRequest struct {
	Lat *float64 `json:"lat"`
	Lng *float64 `json:"lng"`
}

type ridersHandler struct {
	svc *riders.Service
}

func (h *ridersHandler) updateLocation(w http.ResponseWriter, r *http.Request) {
	principal, ok := auth.PrincipalFromContext(r.Context())
	if !ok {
		writeError(w, http.StatusUnauthorized, CodeUnauthorized, "bearer token required")
		return
	}
	if principal.Role != auth.RoleRider {
		writeError(w, http.StatusForbidden, CodeForbidden, "rider role required")
		return
	}
	if !isValidUUID(principal.ID) {
		writeError(w, http.StatusUnauthorized, CodeUnauthorized, "invalid bearer token subject")
		return
	}
	if !isValidUUID(principal.CityID) {
		writeError(w, http.StatusUnauthorized, CodeUnauthorized, "invalid bearer token claims")
		return
	}

	// The rider id is used in Redis keys (ping:, pos:), so it is normalised to
	// the lowercase form Postgres returns: the offline sweep looks the keys up
	// by that form.
	riderID := strings.ToLower(principal.ID)
	pathID := strings.TrimSpace(r.PathValue("id"))
	if !isValidUUID(pathID) {
		writeError(w, http.StatusBadRequest, CodeValidationError, "rider id must be a valid UUID")
		return
	}
	if !strings.EqualFold(pathID, riderID) {
		writeError(w, http.StatusForbidden, CodeForbidden, "riders can only update their own location")
		return
	}

	var req riderLocationRequest
	if err := decodeJSONObject(w, r, maxRiderLocationBodyBytes, &req); err != nil {
		writeError(w, http.StatusBadRequest, CodeValidationError, err.Error())
		return
	}
	if req.Lat == nil || req.Lng == nil {
		writeError(w, http.StatusBadRequest, CodeValidationError, "lat and lng are required")
		return
	}
	if math.IsNaN(*req.Lat) || math.IsInf(*req.Lat, 0) || *req.Lat < -90 || *req.Lat > 90 {
		writeError(w, http.StatusBadRequest, CodeValidationError, "lat must be a finite number in [-90, 90]")
		return
	}
	if math.IsNaN(*req.Lng) || math.IsInf(*req.Lng, 0) || *req.Lng < -180 || *req.Lng > 180 {
		writeError(w, http.StatusBadRequest, CodeValidationError, "lng must be a finite number in [-180, 180]")
		return
	}

	if err := h.svc.RecordLocation(r.Context(), principal.CityID, riderID, *req.Lat, *req.Lng); err != nil {
		writeRiderError(w, riderID, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// writeRiderError maps a rider service error to the standard error envelope.
// A token whose subject is not a rider of its city is an identity problem, not
// an authorization one, so it is reported as 401 like an unknown customer on
// the order routes.
func writeRiderError(w http.ResponseWriter, riderID string, err error) {
	switch {
	case errors.Is(err, riders.ErrValidation):
		writeError(w, http.StatusBadRequest, CodeValidationError, err.Error())
	case errors.Is(err, riders.ErrRiderNotFound):
		writeError(w, http.StatusUnauthorized, CodeUnauthorized, "unknown rider")
	default:
		log.Printf("riders: update location for rider %s: %v", riderID, err)
		writeError(w, http.StatusInternalServerError, codeInternalError, "internal server error")
	}
}
