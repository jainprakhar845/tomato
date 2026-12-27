package dispatch

import (
	"context"
	"errors"
	"fmt"
	"log"
	"strings"
	"time"

	"github.com/jainprakhar845/tomato/internal/platform/clock"
	"github.com/jainprakhar845/tomato/internal/tracking"
	"github.com/jainprakhar845/tomato/internal/types"
)

const (
	// DefaultOfferTTL is the default offer lifetime (PLAN §14).
	DefaultOfferTTL = 30 * time.Second
	// DefaultDBLeaseFallback is the fallback assignment lease used only when
	// pos:{rider_id} is missing in Redis (PLAN §4.4, §14).
	DefaultDBLeaseFallback = 900 * time.Second
	// reenqueueTimeout bounds the post-commit wake-up XADD after lazy expiry
	// or CAPACITY revocation.
	reenqueueTimeout = 2 * time.Second
)

// ErrValidation is returned when an offer service input is missing or malformed.
var ErrValidation = errors.New("invalid offer input")

// DispatchEnqueuer publishes READY-order dispatch wake-up jobs after commit.
type DispatchEnqueuer interface {
	EnqueueReady(ctx context.Context, orderID, cityID string) error
}

type offerStore interface {
	CreateOffer(ctx context.Context, params CreateOfferParams) (types.Offer, error)
	ListActiveOffersForRider(ctx context.Context, riderID, cityID string) ([]types.RiderOfferSummary, error)
	AcceptOffer(ctx context.Context, params AcceptOfferParams) (AcceptOfferOutcome, error)
}

// AcceptResult is returned by OfferService.AcceptOffer on success.
type AcceptResult struct {
	OfferID string
	OrderID string
	Status  types.OfferStatus
}

type trackingChannelWriter interface {
	AddRiderOrder(ctx context.Context, riderID, orderID string, geo tracking.OrderGeo) error
}

// OfferService manages offer creation, listing, and acceptance.
type OfferService struct {
	store           offerStore
	enqueuer        DispatchEnqueuer
	publisher       tracking.Publisher
	tracking        trackingChannelWriter
	clock           clock.Clock
	offerTTL        time.Duration
	dbLeaseFallback time.Duration
}

// NewOfferService returns an OfferService backed by store.
func NewOfferService(store offerStore) *OfferService {
	return &OfferService{
		store:           store,
		clock:           clock.System{},
		offerTTL:        DefaultOfferTTL,
		dbLeaseFallback: DefaultDBLeaseFallback,
	}
}

// WithPublisher configures the post-commit tracking event publisher.
func (s *OfferService) WithPublisher(p tracking.Publisher) *OfferService {
	s.publisher = p
	return s
}

// WithTracking configures the post-commit Redis tracking channel writer for
// orders_of: and ordergeo:.
func (s *OfferService) WithTracking(t trackingChannelWriter) *OfferService {
	s.tracking = t
	return s
}

// WithClock configures the clock used to timestamp published assignment events.
func (s *OfferService) WithClock(clk clock.Clock) *OfferService {
	if clk != nil {
		s.clock = clk
	}
	return s
}

// WithEnqueuer configures the post-commit wake-up enqueuer used when an
// expired offer is lazily closed or an offer is revoked for CAPACITY.
func (s *OfferService) WithEnqueuer(e DispatchEnqueuer) *OfferService {
	s.enqueuer = e
	return s
}

// WithOfferTTL configures OFFER_TTL_SECONDS. Non-positive values are ignored.
func (s *OfferService) WithOfferTTL(d time.Duration) *OfferService {
	if d > 0 {
		s.offerTTL = d
	}
	return s
}

// WithDBLeaseFallback configures ASSIGNMENT_DB_LEASE_FALLBACK_SECONDS.
// Non-positive values are ignored.
func (s *OfferService) WithDBLeaseFallback(d time.Duration) *OfferService {
	if d > 0 {
		s.dbLeaseFallback = d
	}
	return s
}

// CreateOffer validates UUID arguments and creates one OFFERED offer for
// (orderID, riderID) in expectedCityID.
func (s *OfferService) CreateOffer(ctx context.Context, orderID, expectedCityID, riderID string) (types.Offer, error) {
	if s == nil || s.store == nil {
		return types.Offer{}, errors.New("dispatch: offer service is not configured")
	}
	orderID, err := normalizeUUID(orderID, "order_id")
	if err != nil {
		return types.Offer{}, err
	}
	expectedCityID, err = normalizeUUID(expectedCityID, "city_id")
	if err != nil {
		return types.Offer{}, err
	}
	riderID, err = normalizeUUID(riderID, "rider_id")
	if err != nil {
		return types.Offer{}, err
	}
	ttl := s.offerTTL
	if ttl <= 0 {
		ttl = DefaultOfferTTL
	}
	return s.store.CreateOffer(ctx, CreateOfferParams{
		OrderID:        orderID,
		ExpectedCityID: expectedCityID,
		RiderID:        riderID,
		OfferTTL:       ttl,
	})
}

// ListOffers returns active, unexpired offers for riderID within cityID.
func (s *OfferService) ListOffers(ctx context.Context, riderID, cityID string) ([]types.RiderOfferSummary, error) {
	if s == nil || s.store == nil {
		return nil, errors.New("dispatch: offer service is not configured")
	}
	riderID, err := normalizeUUID(riderID, "rider_id")
	if err != nil {
		return nil, err
	}
	cityID, err = normalizeUUID(cityID, "city_id")
	if err != nil {
		return nil, err
	}
	return s.store.ListActiveOffersForRider(ctx, riderID, cityID)
}

// AcceptOffer validates input, runs the transactional accept flow, and emits a
// best-effort post-commit dispatch wake-up if the offer was lazily expired or
// revoked for CAPACITY. Enqueue failures are logged only so committed state is
// never misreported as a 500.
func (s *OfferService) AcceptOffer(ctx context.Context, riderID, callerCityID, offerID string) (AcceptResult, error) {
	if s == nil || s.store == nil {
		return AcceptResult{}, errors.New("dispatch: offer service is not configured")
	}
	riderID, err := normalizeUUID(riderID, "rider_id")
	if err != nil {
		return AcceptResult{}, err
	}
	callerCityID, err = normalizeUUID(callerCityID, "city_id")
	if err != nil {
		return AcceptResult{}, err
	}
	offerID, err = normalizeUUID(offerID, "offer_id")
	if err != nil {
		return AcceptResult{}, err
	}
	fallback := s.dbLeaseFallback
	if fallback <= 0 {
		fallback = DefaultDBLeaseFallback
	}

	outcome, err := s.store.AcceptOffer(ctx, AcceptOfferParams{
		OfferID:         offerID,
		RiderID:         riderID,
		CallerCityID:    callerCityID,
		DBLeaseFallback: fallback,
	})
	if err != nil {
		return AcceptResult{}, err
	}

	if outcome.Reenqueue {
		s.reenqueueAfterCommit(ctx, outcome.OrderID, outcome.CityID)
	}

	switch outcome.Kind {
	case acceptOutcomeAccepted:
		s.recordAcceptedTracking(ctx, outcome)
		return AcceptResult{
			OfferID: outcome.OfferID,
			OrderID: outcome.OrderID,
			Status:  types.OfferAccepted,
		}, nil
	case acceptOutcomeExpired:
		return AcceptResult{}, fmt.Errorf("%w: %s", ErrOfferExpired, outcome.OfferID)
	case acceptOutcomeCapacityExceeded:
		return AcceptResult{}, fmt.Errorf("%w: rider %s", ErrCapacityExceeded, riderID)
	default:
		return AcceptResult{}, fmt.Errorf("dispatch: unexpected accept outcome %d", outcome.Kind)
	}
}

func (s *OfferService) recordAcceptedTracking(ctx context.Context, outcome AcceptOfferOutcome) {
	if s.tracking == nil && s.publisher == nil {
		return
	}
	postCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), reenqueueTimeout)
	defer cancel()

	if s.tracking != nil {
		err := s.tracking.AddRiderOrder(postCtx, outcome.RiderID, outcome.OrderID, tracking.OrderGeo{
			RestLat: outcome.RestLat,
			RestLng: outcome.RestLng,
			DestLat: outcome.DestLat,
			DestLng: outcome.DestLng,
			Status:  outcome.OrderStatus,
		})
		if err != nil {
			log.Printf("dispatch: add tracking keys for order %s rider %s: %v", outcome.OrderID, outcome.RiderID, err)
		}
	}

	if s.publisher != nil {
		rID := outcome.RiderID
		var assignID *string
		if outcome.AssignmentID != "" {
			id := outcome.AssignmentID
			assignID = &id
		}
		var token *int64
		if outcome.FencingToken > 0 {
			tok := outcome.FencingToken
			token = &tok
		}
		clk := s.clock
		if clk == nil {
			clk = clock.System{}
		}
		ev, err := tracking.NewAssignmentEvent(tracking.AssignmentPayload{
			OrderID:      outcome.OrderID,
			RiderID:      &rID,
			Status:       string(types.AssignmentActive),
			AssignmentID: assignID,
			FencingToken: token,
			At:           clk.Now().UTC(),
		})
		if err != nil {
			log.Printf("dispatch: build assignment event for order %s: %v", outcome.OrderID, err)
			return
		}
		if err := s.publisher.PublishEvent(postCtx, outcome.OrderID, ev); err != nil {
			log.Printf("dispatch: publish assignment event for order %s: %v", outcome.OrderID, err)
		}
	}
}

func (s *OfferService) reenqueueAfterCommit(ctx context.Context, orderID, cityID string) {
	if s.enqueuer == nil {
		log.Printf("dispatch: enqueuer not configured for re-enqueue of order %s", orderID)
		return
	}
	enqCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), reenqueueTimeout)
	defer cancel()
	if err := s.enqueuer.EnqueueReady(enqCtx, orderID, cityID); err != nil {
		log.Printf("dispatch: re-enqueue order %s after offer release: %v", orderID, err)
	}
}

func normalizeUUID(raw, field string) (string, error) {
	s := strings.ToLower(strings.TrimSpace(raw))
	if !isUUID(s) {
		return "", fmt.Errorf("%w: %s must be a valid UUID", ErrValidation, field)
	}
	return s, nil
}

func isUUID(s string) bool {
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
