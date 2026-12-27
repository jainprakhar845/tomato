package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"math"
	"net/http"
	"strings"
	"time"

	"github.com/jainprakhar845/tomato/internal/auth"
	"github.com/jainprakhar845/tomato/internal/orders"
	"github.com/jainprakhar845/tomato/internal/types"
)

const (
	// maxCreateOrderBodyBytes bounds the POST /api/orders request payload.
	maxCreateOrderBodyBytes = 1 << 20 // 1 MiB
	codeInternalError       = "INTERNAL_ERROR"
)

// DispatchEnqueuer publishes READY-order wake-up jobs after the database
// transaction commits. Handlers only enqueue; dispatch runs in the worker.
type DispatchEnqueuer interface {
	EnqueueReady(ctx context.Context, orderID, cityID string) error
}

type ordersHandler struct {
	svc      *orders.Service
	enqueuer DispatchEnqueuer
}

type updateStatusRequest struct {
	Status string `json:"status"`
}

type coordDTO struct {
	Lat *float64 `json:"lat"`
	Lng *float64 `json:"lng"`
}

type createOrderItemDTO struct {
	ItemID *string `json:"item_id"`
	Name   *string `json:"name"`
	Qty    int     `json:"qty"`
	Price  float64 `json:"price"`
}

// createOrderRequest accepts flat coordinates or nested delivery/location
// coordinates. Unknown fields are ignored per docs/PLAN.md §7.
//
// AMBIGUITY: A11 (flexible order-creation body; see docs/ambiguous-not-focused.md).
type createOrderRequest struct {
	RestaurantID string               `json:"restaurant_id"`
	Lat          *float64             `json:"lat"`
	Lng          *float64             `json:"lng"`
	Delivery     *coordDTO            `json:"delivery"`
	Location     *coordDTO            `json:"location"`
	Items        []createOrderItemDTO `json:"items"`
	Total        *float64             `json:"total"`
}

type orderResponse struct {
	ID             string     `json:"id"`
	CityID         string     `json:"city_id"`
	RestaurantID   string     `json:"restaurant_id"`
	CustomerID     string     `json:"customer_id"`
	IdempotencyKey string     `json:"idempotency_key"`
	Status         string     `json:"status"`
	CancelReason   *string    `json:"cancel_reason,omitempty"`
	Total          float64    `json:"total"`
	RiderID        *string    `json:"rider_id,omitempty"`
	DeliveryLat    float64    `json:"delivery_lat"`
	DeliveryLng    float64    `json:"delivery_lng"`
	PaymentDueAt   time.Time  `json:"payment_due_at"`
	PlacedAt       time.Time  `json:"placed_at"`
	AcceptedAt     *time.Time `json:"accepted_at,omitempty"`
	ReadyAt        *time.Time `json:"ready_at,omitempty"`
	PickedUpAt     *time.Time `json:"picked_up_at,omitempty"`
	DeliveredAt    *time.Time `json:"delivered_at,omitempty"`
	CancelledAt    *time.Time `json:"cancelled_at,omitempty"`
	CreatedAt      time.Time  `json:"created_at"`
	UpdatedAt      time.Time  `json:"updated_at"`
}

func toOrderResponse(o types.Order) orderResponse {
	var cancelReason *string
	if o.CancelReason != nil {
		s := string(*o.CancelReason)
		cancelReason = &s
	}
	return orderResponse{
		ID:             o.ID,
		CityID:         o.CityID,
		RestaurantID:   o.RestaurantID,
		CustomerID:     o.CustomerID,
		IdempotencyKey: o.IdempotencyKey,
		Status:         string(o.Status),
		CancelReason:   cancelReason,
		Total:          o.Total,
		RiderID:        o.AssignedRiderID,
		DeliveryLat:    o.DeliveryLat,
		DeliveryLng:    o.DeliveryLng,
		PaymentDueAt:   o.PaymentDueAt,
		PlacedAt:       o.PlacedAt,
		AcceptedAt:     o.AcceptedAt,
		ReadyAt:        o.ReadyAt,
		PickedUpAt:     o.PickedUpAt,
		DeliveredAt:    o.DeliveredAt,
		CancelledAt:    o.CancelledAt,
		CreatedAt:      o.CreatedAt,
		UpdatedAt:      o.UpdatedAt,
	}
}

func (h *ordersHandler) create(w http.ResponseWriter, r *http.Request) {
	principal, ok := auth.PrincipalFromContext(r.Context())
	if !ok {
		writeError(w, http.StatusUnauthorized, CodeUnauthorized, "bearer token required")
		return
	}
	if !isValidUUID(principal.ID) {
		writeError(w, http.StatusUnauthorized, CodeUnauthorized, "unknown customer")
		return
	}

	idemKey := strings.TrimSpace(r.Header.Get("Idempotency-Key"))
	if idemKey == "" {
		writeError(w, http.StatusBadRequest, CodeValidationError, "Idempotency-Key header is required")
		return
	}

	var req createOrderRequest
	if err := decodeJSONObject(w, r, maxCreateOrderBodyBytes, &req); err != nil {
		writeError(w, http.StatusBadRequest, CodeValidationError, err.Error())
		return
	}

	restaurantID := strings.TrimSpace(req.RestaurantID)
	if !isValidUUID(restaurantID) {
		writeError(w, http.StatusBadRequest, CodeValidationError, "restaurant_id must be a valid UUID")
		return
	}

	lat, lng, err := extractCoordinates(req)
	if err != nil {
		writeError(w, http.StatusBadRequest, CodeValidationError, err.Error())
		return
	}

	items := make([]orders.CreateOrderItem, len(req.Items))
	for i, it := range req.Items {
		items[i] = orders.CreateOrderItem{
			ItemID: it.ItemID,
			Name:   it.Name,
			Qty:    it.Qty,
			Price:  it.Price,
		}
	}

	result, err := h.svc.CreateOrder(r.Context(), orders.CreateOrderInput{
		CustomerID:     principal.ID,
		CustomerCityID: principal.CityID,
		IdempotencyKey: idemKey,
		RestaurantID:   restaurantID,
		DeliveryLat:    lat,
		DeliveryLng:    lng,
		Items:          items,
		Total:          req.Total,
	})
	if err != nil {
		writeOrderError(w, err)
		return
	}

	status := http.StatusOK
	if result.Created {
		status = http.StatusCreated
	}
	writeJSON(w, status, toOrderResponse(result.Order))
}

func (h *ordersHandler) get(w http.ResponseWriter, r *http.Request) {
	principal, ok := auth.PrincipalFromContext(r.Context())
	if !ok {
		writeError(w, http.StatusUnauthorized, CodeUnauthorized, "bearer token required")
		return
	}
	if !isValidUUID(principal.ID) {
		writeError(w, http.StatusUnauthorized, CodeUnauthorized, "invalid bearer token subject")
		return
	}

	actor, ok := actorKindFromRole(principal.Role)
	if !ok {
		writeError(w, http.StatusForbidden, CodeForbidden, "role not allowed")
		return
	}

	orderID := strings.TrimSpace(r.PathValue("id"))
	if !isValidUUID(orderID) {
		writeError(w, http.StatusBadRequest, CodeValidationError, "order id must be a valid UUID")
		return
	}

	order, err := h.svc.GetOrder(r.Context(), orderID, actor, principal.ID)
	if err != nil {
		writeOrderError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, toOrderResponse(order))
}

func (h *ordersHandler) updateStatus(w http.ResponseWriter, r *http.Request) {
	principal, ok := auth.PrincipalFromContext(r.Context())
	if !ok {
		writeError(w, http.StatusUnauthorized, CodeUnauthorized, "bearer token required")
		return
	}
	if !isValidUUID(principal.ID) {
		writeError(w, http.StatusUnauthorized, CodeUnauthorized, "invalid bearer token subject")
		return
	}

	actor, ok := actorKindFromRole(principal.Role)
	if !ok {
		writeError(w, http.StatusForbidden, CodeForbidden, "role not allowed")
		return
	}

	orderID := strings.TrimSpace(r.PathValue("id"))
	if !isValidUUID(orderID) {
		writeError(w, http.StatusBadRequest, CodeValidationError, "order id must be a valid UUID")
		return
	}

	var req updateStatusRequest
	if err := decodeJSONObject(w, r, maxCreateOrderBodyBytes, &req); err != nil {
		writeError(w, http.StatusBadRequest, CodeValidationError, err.Error())
		return
	}

	target, err := parseTargetStatus(req.Status)
	if err != nil {
		writeError(w, http.StatusBadRequest, CodeValidationError, err.Error())
		return
	}

	switch target {
	case types.StatusReady:
		if actor != orders.ActorRestaurant {
			writeError(w, http.StatusForbidden, CodeForbidden, "only the restaurant can mark an order READY")
			return
		}
		order, err := h.svc.MarkReady(r.Context(), orderID, actor, principal.ID)
		if err != nil {
			writeOrderError(w, err)
			return
		}
		// The READY transition and dispatch_state row are already committed.
		// XADD is only a wake-up; if it fails, log it and return 200 because
		// the reconciler (T26) re-enqueues READY orders from dispatch_state.
		if h.enqueuer == nil {
			log.Printf("orders: dispatch enqueuer not configured for ready order %s", order.ID)
		} else if err := h.enqueuer.EnqueueReady(r.Context(), order.ID, order.CityID); err != nil {
			log.Printf("orders: enqueue dispatch ready for order %s: %v", order.ID, err)
		}
		writeJSON(w, http.StatusOK, toOrderResponse(order))
	case types.StatusPickedUp, types.StatusDelivered:
		if actor != orders.ActorRider {
			writeError(w, http.StatusForbidden, CodeForbidden, "only the assigned rider can mark an order "+string(target))
			return
		}
		if !isValidUUID(principal.CityID) {
			writeError(w, http.StatusUnauthorized, CodeUnauthorized, "invalid bearer token claims")
			return
		}
		riderID := strings.ToLower(principal.ID)
		riderCityID := strings.ToLower(principal.CityID)
		var (
			order types.Order
			err   error
		)
		if target == types.StatusPickedUp {
			order, err = h.svc.MarkPickedUp(r.Context(), orderID, actor, riderID, riderCityID)
		} else {
			order, err = h.svc.MarkDelivered(r.Context(), orderID, actor, riderID, riderCityID)
		}
		if err != nil {
			writeOrderError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, toOrderResponse(order))
	case types.StatusCancelled:
		if actor != orders.ActorCustomer && actor != orders.ActorAdmin {
			writeError(w, http.StatusForbidden, CodeForbidden, "only the customer or admin can cancel an order")
			return
		}
		order, err := h.svc.CancelOrder(r.Context(), orderID, actor, strings.ToLower(principal.ID))
		if err != nil {
			writeOrderError(w, err)
			return
		}
		// T19 will publish status event; T20 will remove the order from orders_of:.
		writeJSON(w, http.StatusOK, toOrderResponse(order))
	default:
		writeError(w, http.StatusConflict, CodeIllegalTransition, "transition to "+string(target)+" is not allowed")
	}
}

// parseTargetStatus validates the status string from POST /api/orders/:id/status.
// "CANCEL" is accepted as an alias for "CANCELLED" (docs/PLAN.md §7 #2).
func parseTargetStatus(raw string) (types.OrderStatus, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return "", errors.New("status is required")
	}
	if s == "CANCEL" {
		return types.StatusCancelled, nil
	}
	switch types.OrderStatus(s) {
	case types.StatusPlaced,
		types.StatusAccepted,
		types.StatusReady,
		types.StatusPickedUp,
		types.StatusDelivered,
		types.StatusCancelled:
		return types.OrderStatus(s), nil
	default:
		return "", errors.New("unknown status: " + s)
	}
}

// actorKindFromRole explicitly maps JWT roles to order ActorKind values so
// unknown roles fail closed and can never fall through to an allowed actor.
func actorKindFromRole(role auth.Role) (orders.ActorKind, bool) {
	switch role {
	case auth.RoleCustomer:
		return orders.ActorCustomer, true
	case auth.RoleRestaurant:
		return orders.ActorRestaurant, true
	case auth.RoleRider:
		return orders.ActorRider, true
	case auth.RoleAdmin:
		return orders.ActorAdmin, true
	default:
		return "", false
	}
}

func writeOrderError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, orders.ErrValidation):
		writeError(w, http.StatusBadRequest, CodeValidationError, err.Error())
	case errors.Is(err, orders.ErrCustomerNotFound):
		writeError(w, http.StatusUnauthorized, CodeUnauthorized, "unknown customer")
	case errors.Is(err, orders.ErrRiderNotFound):
		writeError(w, http.StatusUnauthorized, CodeUnauthorized, "unknown rider")
	case errors.Is(err, orders.ErrRiderNotAssigned):
		writeError(w, http.StatusConflict, CodeConflict, "rider is not actively assigned to this order")
	case errors.Is(err, orders.ErrCrossCityOrder):
		writeError(w, http.StatusForbidden, CodeForbidden, "cannot place order for a restaurant in another city")
	case errors.Is(err, orders.ErrForbidden):
		writeError(w, http.StatusForbidden, CodeForbidden, "not authorized to access this order")
	case errors.Is(err, orders.ErrRestaurantNotFound):
		writeError(w, http.StatusNotFound, CodeNotFound, "restaurant not found")
	case errors.Is(err, orders.ErrOrderNotFound):
		writeError(w, http.StatusNotFound, CodeNotFound, "order not found")
	case errors.Is(err, orders.ErrIllegalTransition):
		writeError(w, http.StatusConflict, CodeIllegalTransition, err.Error())
	case errors.Is(err, orders.ErrIdempotencyKeyReused):
		writeError(w, http.StatusConflict, CodeIdempotencyKeyReused, "idempotency key reused with a different request body")
	default:
		writeError(w, http.StatusInternalServerError, codeInternalError, "internal server error")
	}
}

func decodeJSONObject(w http.ResponseWriter, r *http.Request, maxBytes int64, dst any) error {
	r.Body = http.MaxBytesReader(w, r.Body, maxBytes)
	dec := json.NewDecoder(r.Body)
	raw := json.RawMessage{}
	if err := dec.Decode(&raw); err != nil {
		return errors.New("request body must be valid JSON")
	}
	trimmed := strings.TrimSpace(string(raw))
	if !strings.HasPrefix(trimmed, "{") {
		return errors.New("request body must be a JSON object")
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		return errors.New("request body must contain a single JSON object")
	}
	if err := json.Unmarshal(raw, dst); err != nil {
		return errors.New("request body has invalid field types")
	}
	return nil
}

// extractCoordinates reads a (lat, lng) pair from flat fields, delivery, or
// location. Partial pairs and conflicting sources are rejected.
//
// AMBIGUITY: A11 (flexible order-creation body; see docs/ambiguous-not-focused.md).
func extractCoordinates(req createOrderRequest) (float64, float64, error) {
	type namedCoord struct {
		name string
		lat  *float64
		lng  *float64
	}
	sources := []namedCoord{
		{name: "coordinates", lat: req.Lat, lng: req.Lng},
	}
	if req.Delivery != nil {
		sources = append(sources, namedCoord{name: "delivery", lat: req.Delivery.Lat, lng: req.Delivery.Lng})
	}
	if req.Location != nil {
		sources = append(sources, namedCoord{name: "location", lat: req.Location.Lat, lng: req.Location.Lng})
	}

	var (
		found bool
		lat   float64
		lng   float64
	)
	for _, s := range sources {
		if s.lat == nil && s.lng == nil {
			continue
		}
		if s.lat == nil || s.lng == nil {
			return 0, 0, errors.New(s.name + " must include both lat and lng")
		}
		if math.IsNaN(*s.lat) || math.IsInf(*s.lat, 0) || math.IsNaN(*s.lng) || math.IsInf(*s.lng, 0) {
			return 0, 0, errors.New(s.name + " must be finite numbers")
		}
		if !found {
			lat, lng = *s.lat, *s.lng
			found = true
			continue
		}
		if *s.lat != lat || *s.lng != lng {
			return 0, 0, errors.New("conflicting delivery coordinates")
		}
	}
	if !found {
		return 0, 0, errors.New("delivery coordinates (lat and lng) are required")
	}
	return lat, lng, nil
}

func isValidUUID(s string) bool {
	if len(s) != 36 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if i == 8 || i == 13 || i == 18 || i == 23 {
			if c != '-' {
				return false
			}
			continue
		}
		isHex := (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')
		if !isHex {
			return false
		}
	}
	return true
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(v); err != nil {
		// Status and headers are already sent; client likely disconnected.
		return
	}
}
