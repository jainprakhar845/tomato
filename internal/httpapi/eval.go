package httpapi

import (
	"errors"
	"log"
	"net/http"

	"github.com/jainprakhar845/tomato/internal/eval"
)

const maxEvalBodyBytes = 1 << 20

type evalHandler struct {
	svc *eval.Service
}

type evalNearRequest struct {
	Lat *float64 `json:"lat"`
	Lng *float64 `json:"lng"`
}

// evalActorsRequest matches the exact contract in docs/BRIEF.md:
// {"riders": n, "restaurants": n, "customers": n, "near": {"lat", "lng"}, "rider_capacity": 2}
type evalActorsRequest struct {
	Riders        *int             `json:"riders"`
	Restaurants   *int             `json:"restaurants"`
	Customers     *int             `json:"customers"`
	Near          *evalNearRequest `json:"near"`
	RiderCapacity *int             `json:"rider_capacity"`
}

type evalRiderDTO struct {
	ID       string `json:"id"`
	Token    string `json:"token"`
	Capacity int    `json:"capacity"`
}

type evalActorDTO struct {
	ID    string `json:"id"`
	Token string `json:"token"`
}

// evalActorsResponse matches the exact contract in docs/BRIEF.md:
// {"riders": [{"id", "token", "capacity"}], "restaurants": [{"id", "token"}], "customers": [{"id", "token"}]}
type evalActorsResponse struct {
	Riders      []evalRiderDTO `json:"riders"`
	Restaurants []evalActorDTO `json:"restaurants"`
	Customers   []evalActorDTO `json:"customers"`
}

type evalAdminResponse struct {
	ID    string `json:"id"`
	Token string `json:"token"`
}

// createActors seeds riders, restaurants, and customers in the shared eval city.
//
// OUT-OF-BRIEF: A9 (eval actor seeding; mounted only when EVAL_ENABLED=true).
func (h *evalHandler) createActors(w http.ResponseWriter, r *http.Request) {
	var req evalActorsRequest
	if err := decodeJSONObject(w, r, maxEvalBodyBytes, &req); err != nil {
		writeError(w, http.StatusBadRequest, CodeValidationError, err.Error())
		return
	}
	if req.Near == nil || req.Near.Lat == nil || req.Near.Lng == nil {
		writeError(w, http.StatusBadRequest, CodeValidationError, "near.lat and near.lng are required")
		return
	}

	ridersCount := 0
	if req.Riders != nil {
		ridersCount = *req.Riders
	}
	restaurantsCount := 0
	if req.Restaurants != nil {
		restaurantsCount = *req.Restaurants
	}
	customersCount := 0
	if req.Customers != nil {
		customersCount = *req.Customers
	}
	capacity := eval.DefaultRiderCapacity
	if req.RiderCapacity != nil {
		capacity = *req.RiderCapacity
	}

	result, err := h.svc.SeedActors(r.Context(), eval.SeedActorsInput{
		Riders:        ridersCount,
		Restaurants:   restaurantsCount,
		Customers:     customersCount,
		Near:          eval.Coords{Lat: *req.Near.Lat, Lng: *req.Near.Lng},
		RiderCapacity: capacity,
	})
	if err != nil {
		if errors.Is(err, eval.ErrValidation) {
			writeError(w, http.StatusBadRequest, CodeValidationError, err.Error())
			return
		}
		log.Printf("eval: seed actors: %v", err)
		writeError(w, http.StatusInternalServerError, codeInternalError, "internal server error")
		return
	}

	resp := evalActorsResponse{
		Riders:      make([]evalRiderDTO, 0, len(result.Riders)),
		Restaurants: make([]evalActorDTO, 0, len(result.Restaurants)),
		Customers:   make([]evalActorDTO, 0, len(result.Customers)),
	}
	for _, r := range result.Riders {
		resp.Riders = append(resp.Riders, evalRiderDTO{
			ID:       r.ID,
			Token:    r.Token,
			Capacity: r.Capacity,
		})
	}
	for _, rest := range result.Restaurants {
		resp.Restaurants = append(resp.Restaurants, evalActorDTO{
			ID:    rest.ID,
			Token: rest.Token,
		})
	}
	for _, c := range result.Customers {
		resp.Customers = append(resp.Customers, evalActorDTO{
			ID:    c.ID,
			Token: c.Token,
		})
	}
	writeJSON(w, http.StatusOK, resp)
}

// issueAdmin mints a fresh 48 h admin JWT for the fixed admin identity. The
// request body is ignored (PLAN §7 #13).
//
// OUT-OF-BRIEF: A13 (single fixed admin identity; mounted only when EVAL_ENABLED=true).
func (h *evalHandler) issueAdmin(w http.ResponseWriter, _ *http.Request) {
	result, err := h.svc.IssueAdminToken()
	if err != nil {
		log.Printf("eval: issue admin token: %v", err)
		writeError(w, http.StatusInternalServerError, codeInternalError, "internal server error")
		return
	}
	writeJSON(w, http.StatusOK, evalAdminResponse{
		ID:    result.ID,
		Token: result.Token,
	})
}
