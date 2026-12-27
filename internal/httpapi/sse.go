package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"strings"
	"time"

	"github.com/jainprakhar845/tomato/internal/auth"
	"github.com/jainprakhar845/tomato/internal/orders"
	"github.com/jainprakhar845/tomato/internal/tracking"
	"github.com/jainprakhar845/tomato/internal/types"
)

const defaultSSEKeepalive = 15 * time.Second

// TrackingOrderReader loads and authorizes an order for SSE snapshots.
type TrackingOrderReader interface {
	GetOrder(ctx context.Context, orderID string, actor orders.ActorKind, actorID string) (types.Order, error)
}

// TrackingRedisReader reads rider positions and cached order geometry from
// Redis for SSE snapshots.
type TrackingRedisReader interface {
	GetRiderPos(ctx context.Context, riderID string) (tracking.RiderPos, bool, error)
	GetOrderGeo(ctx context.Context, orderID string) (tracking.OrderGeo, bool, error)
}

// TrackingConfig configures the GET /api/orders/{id}/track SSE handler.
type TrackingConfig struct {
	Orders       TrackingOrderReader
	Tracking     TrackingRedisReader
	Hub          *tracking.Hub
	Keepalive    time.Duration
	ETASpeedKmph float64
}

type sseHandler struct {
	orders       TrackingOrderReader
	tracking     TrackingRedisReader
	hub          *tracking.Hub
	keepalive    time.Duration
	etaSpeedKmph float64
}

func newSSEHandler(cfg TrackingConfig) *sseHandler {
	keepalive := cfg.Keepalive
	if keepalive <= 0 {
		keepalive = defaultSSEKeepalive
	}
	speed := cfg.ETASpeedKmph
	if speed <= 0 {
		speed = tracking.DefaultETASpeedKmph
	}
	return &sseHandler{
		orders:       cfg.Orders,
		tracking:     cfg.Tracking,
		hub:          cfg.Hub,
		keepalive:    keepalive,
		etaSpeedKmph: speed,
	}
}

// track serves GET /api/orders/{id}/track as Server-Sent Events (PLAN §7 #7, §10).
//
// The connection is registered in the hub BEFORE the initial snapshot is read
// (R33). Authorization runs as part of reading the snapshot so unauthorized
// callers still receive the standard JSON 403/404 envelope before any SSE
// headers are written.
func (h *sseHandler) track(w http.ResponseWriter, r *http.Request) {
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

	orderID := strings.ToLower(strings.TrimSpace(r.PathValue("id")))
	if !isValidUUID(orderID) {
		writeError(w, http.StatusBadRequest, CodeValidationError, "order id must be a valid UUID")
		return
	}

	flusher, ok := w.(http.Flusher)
	if !ok {
		writeError(w, http.StatusInternalServerError, codeInternalError, "streaming unsupported")
		return
	}
	if h.orders == nil || h.hub == nil {
		writeError(w, http.StatusInternalServerError, codeInternalError, "tracking is not configured")
		return
	}

	// Register BEFORE reading the snapshot so any event published while the
	// snapshot is being read is buffered and delivered right after it (R33).
	sub := h.hub.Subscribe(orderID)
	defer h.hub.Unsubscribe(sub)

	snapshot, err := h.buildSnapshot(r.Context(), orderID, actor, strings.ToLower(principal.ID))
	if err != nil {
		writeOrderError(w, err)
		return
	}

	hdr := w.Header()
	hdr.Set("Content-Type", "text/event-stream")
	hdr.Set("Cache-Control", "no-cache")
	hdr.Set("Connection", "keep-alive")
	hdr.Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)

	if err := writeSSEEvents(w, flusher, snapshot); err != nil {
		return
	}

	ticker := time.NewTicker(h.keepalive)
	defer ticker.Stop()

	for {
		select {
		case <-r.Context().Done():
			return
		case <-ticker.C:
			if _, err := fmt.Fprint(w, ": keepalive\n\n"); err != nil {
				return
			}
			flusher.Flush()
		case _, ok := <-sub.Resnapshot():
			if !ok {
				return
			}
			refreshed, err := h.buildSnapshot(r.Context(), orderID, actor, strings.ToLower(principal.ID))
			if err != nil {
				if errors.Is(err, orders.ErrForbidden) || errors.Is(err, orders.ErrOrderNotFound) {
					return
				}
				log.Printf("tracking: resnapshot order %s: %v", orderID, err)
				continue
			}
			if err := writeSSEEvents(w, flusher, refreshed); err != nil {
				return
			}
		case ev, ok := <-sub.Events():
			if !ok {
				return
			}
			if err := writeSSEEvent(w, ev); err != nil {
				return
			}
			flusher.Flush()
		}
	}
}

func (h *sseHandler) buildSnapshot(ctx context.Context, orderID string, actor orders.ActorKind, actorID string) ([]tracking.Event, error) {
	order, err := h.orders.GetOrder(ctx, orderID, actor, actorID)
	if err != nil {
		return nil, err
	}

	events := make([]tracking.Event, 0, 4)
	var cancelReason *string
	if order.CancelReason != nil {
		s := string(*order.CancelReason)
		cancelReason = &s
	}
	statusEv, err := tracking.NewStatusEvent(tracking.StatusPayload{
		OrderID:      order.ID,
		Status:       string(order.Status),
		CancelReason: cancelReason,
		RiderID:      order.AssignedRiderID,
		At:           order.UpdatedAt.UTC(),
	})
	if err != nil {
		return nil, err
	}
	events = append(events, statusEv)

	// Emit assignment, location, and ETA only when there is an actively
	// assigned rider and (for location/ETA) a real pos: hash exists in Redis.
	if order.AssignedRiderID != nil {
		fencingToken := order.FencingToken
		assignEv, err := tracking.NewAssignmentEvent(tracking.AssignmentPayload{
			OrderID:      order.ID,
			RiderID:      order.AssignedRiderID,
			Status:       string(types.AssignmentActive),
			AssignmentID: order.ActiveAssignmentID,
			FencingToken: &fencingToken,
			At:           order.UpdatedAt.UTC(),
		})
		if err != nil {
			return nil, err
		}
		events = append(events, assignEv)

		if h.tracking != nil {
			pos, found, posErr := h.tracking.GetRiderPos(ctx, *order.AssignedRiderID)
			if posErr != nil {
				log.Printf("tracking: snapshot read pos for rider %s: %v", *order.AssignedRiderID, posErr)
			} else if found {
				locEv, err := tracking.NewLocationEvent(tracking.LocationPayload{
					OrderID: order.ID,
					RiderID: *order.AssignedRiderID,
					Lat:     pos.Lat,
					Lng:     pos.Lng,
					TS:      pos.TS,
				})
				if err != nil {
					return nil, err
				}
				events = append(events, locEv)

				geo, geoFound, geoErr := h.tracking.GetOrderGeo(ctx, order.ID)
				if geoErr != nil {
					log.Printf("tracking: snapshot read ordergeo for order %s: %v", order.ID, geoErr)
				} else if geoFound {
					// Use Postgres order.Status rather than potentially lagging
					// cached geo.Status for the snapshot ETA.
					eta, etaErr := tracking.CalculateETA(
						pos.Lat, pos.Lng,
						geo.RestLat, geo.RestLng,
						order.DeliveryLat, order.DeliveryLng,
						order.Status,
						h.etaSpeedKmph,
					)
					if etaErr != nil {
						log.Printf("tracking: snapshot calculate eta for order %s: %v", order.ID, etaErr)
					} else {
						etaEv, err := tracking.NewETAEvent(tracking.ETAPayload{
							OrderID:    order.ID,
							ETASeconds: eta.ETASeconds,
							DistanceKm: eta.DistanceKm,
							TS:         pos.TS,
						})
						if err != nil {
							return nil, err
						}
						events = append(events, etaEv)
					}
				}
			}
		}
	}

	return events, nil
}

func writeSSEEvents(w http.ResponseWriter, flusher http.Flusher, events []tracking.Event) error {
	for _, ev := range events {
		if err := writeSSEEvent(w, ev); err != nil {
			return err
		}
	}
	flusher.Flush()
	return nil
}

func writeSSEEvent(w http.ResponseWriter, ev tracking.Event) error {
	var compact bytes.Buffer
	if err := json.Compact(&compact, ev.Data); err != nil {
		return err
	}
	_, err := fmt.Fprintf(w, "event: %s\ndata: %s\n\n", ev.Type, compact.Bytes())
	return err
}
