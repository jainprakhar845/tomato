package httpapi

import (
	"errors"
	"log"
	"math"
	"net/http"
	"strings"

	"github.com/jainprakhar845/tomato/internal/auth"
	"github.com/jainprakhar845/tomato/internal/dispatch"
	"github.com/jainprakhar845/tomato/internal/riders"
)

const maxRiderLocationBodyBytes = 1 << 20

type riderLocationRequest struct {
	Lat *float64 `json:"lat"`
	Lng *float64 `json:"lng"`
}

type riderOfferDTO struct {
	OfferID string `json:"offer_id"`
	OrderID string `json:"order_id"`
}

type listRiderOffersResponse struct {
	Offers []riderOfferDTO `json:"offers"`
}

type acceptOfferResponse struct {
	OfferID string `json:"offer_id"`
	OrderID string `json:"order_id"`
	Status  string `json:"status"`
}

type ridersHandler struct {
	svc *riders.Service
}

type offersHandler struct {
	svc *dispatch.OfferService
}

func authorizeRiderSelf(w http.ResponseWriter, r *http.Request) (cityID, riderID string, ok bool) {
	principal, hasPrincipal := auth.PrincipalFromContext(r.Context())
	if !hasPrincipal {
		writeError(w, http.StatusUnauthorized, CodeUnauthorized, "bearer token required")
		return "", "", false
	}
	if principal.Role != auth.RoleRider {
		writeError(w, http.StatusForbidden, CodeForbidden, "rider role required")
		return "", "", false
	}
	if !isValidUUID(principal.ID) {
		writeError(w, http.StatusUnauthorized, CodeUnauthorized, "invalid bearer token subject")
		return "", "", false
	}
	if !isValidUUID(principal.CityID) {
		writeError(w, http.StatusUnauthorized, CodeUnauthorized, "invalid bearer token claims")
		return "", "", false
	}

	// Normalise IDs to the lowercase form Postgres returns so Redis keys and
	// lookups stay consistent across callers.
	riderID = strings.ToLower(principal.ID)
	cityID = strings.ToLower(principal.CityID)
	pathID := strings.TrimSpace(r.PathValue("id"))
	if !isValidUUID(pathID) {
		writeError(w, http.StatusBadRequest, CodeValidationError, "rider id must be a valid UUID")
		return "", "", false
	}
	if !strings.EqualFold(pathID, riderID) {
		writeError(w, http.StatusForbidden, CodeForbidden, "riders can only access their own resources")
		return "", "", false
	}
	return cityID, riderID, true
}

func (h *ridersHandler) updateLocation(w http.ResponseWriter, r *http.Request) {
	cityID, riderID, ok := authorizeRiderSelf(w, r)
	if !ok {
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

	if err := h.svc.RecordLocation(r.Context(), cityID, riderID, *req.Lat, *req.Lng); err != nil {
		writeRiderError(w, riderID, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *offersHandler) listOffers(w http.ResponseWriter, r *http.Request) {
	cityID, riderID, ok := authorizeRiderSelf(w, r)
	if !ok {
		return
	}

	items, err := h.svc.ListOffers(r.Context(), riderID, cityID)
	if err != nil {
		writeOfferError(w, riderID, err)
		return
	}
	resp := listRiderOffersResponse{Offers: make([]riderOfferDTO, 0, len(items))}
	for _, item := range items {
		resp.Offers = append(resp.Offers, riderOfferDTO{
			OfferID: item.OfferID,
			OrderID: item.OrderID,
		})
	}
	writeJSON(w, http.StatusOK, resp)
}

func (h *offersHandler) acceptOffer(w http.ResponseWriter, r *http.Request) {
	cityID, riderID, ok := authorizeRiderSelf(w, r)
	if !ok {
		return
	}

	offerID := strings.ToLower(strings.TrimSpace(r.PathValue("offerId")))
	if !isValidUUID(offerID) {
		writeError(w, http.StatusBadRequest, CodeValidationError, "offer id must be a valid UUID")
		return
	}

	res, err := h.svc.AcceptOffer(r.Context(), riderID, cityID, offerID)
	if err != nil {
		writeOfferError(w, riderID, err)
		return
	}
	writeJSON(w, http.StatusOK, acceptOfferResponse{
		OfferID: res.OfferID,
		OrderID: res.OrderID,
		Status:  string(res.Status),
	})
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

func writeOfferError(w http.ResponseWriter, riderID string, err error) {
	switch {
	case errors.Is(err, dispatch.ErrValidation):
		writeError(w, http.StatusBadRequest, CodeValidationError, err.Error())
	case errors.Is(err, dispatch.ErrRiderNotFound):
		writeError(w, http.StatusUnauthorized, CodeUnauthorized, "unknown rider")
	case errors.Is(err, dispatch.ErrOfferNotFound):
		writeError(w, http.StatusNotFound, CodeNotFound, "offer not found")
	case errors.Is(err, dispatch.ErrOfferExpired):
		writeError(w, http.StatusConflict, CodeOfferExpired, "offer has expired")
	case errors.Is(err, dispatch.ErrOfferRevoked):
		writeError(w, http.StatusConflict, CodeOfferRevoked, "offer has been revoked")
	case errors.Is(err, dispatch.ErrCapacityExceeded):
		writeError(w, http.StatusConflict, CodeCapacityExceeded, "rider capacity exceeded")
	case errors.Is(err, dispatch.ErrOfferConflict):
		writeError(w, http.StatusConflict, CodeConflict, "offer cannot be accepted")
	default:
		log.Printf("offers: request for rider %s: %v", riderID, err)
		writeError(w, http.StatusInternalServerError, codeInternalError, "internal server error")
	}
}
