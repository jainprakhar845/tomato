package orders

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/jainprakhar845/tomato/internal/platform/clock"
	"github.com/jainprakhar845/tomato/internal/tracking"
	"github.com/jainprakhar845/tomato/internal/types"
	"log"
)

// ErrIllegalTransition is returned when a status change is not in the
// transition table or is attempted by the wrong actor/path.
var ErrIllegalTransition = errors.New("illegal order status transition")

// ErrForbidden is returned when a caller is not authorized to access an order.
var ErrForbidden = errors.New("forbidden order access")

// Rider transition errors.
var (
	ErrRiderNotFound    = errors.New("rider not found in city")
	ErrRiderNotAssigned = errors.New("rider is not actively assigned to this order")
)

// Order creation errors.
var (
	ErrRestaurantNotFound   = errors.New("restaurant not found")
	ErrCustomerNotFound     = errors.New("customer not found")
	ErrIdempotencyKeyReused = errors.New("idempotency key reused with a different request body")
	ErrCrossCityOrder       = errors.New("customer city does not match restaurant city")
	ErrValidation           = errors.New("invalid order input")
)

const (
	defaultPaymentTimeout = 15 * time.Minute
	postCommitTimeout     = 2 * time.Second
	maxOrderAmount        = 9999999999.99 // Postgres NUMERIC(12,2) limit
	maxOrderCents         = 999999999999  // maxOrderAmount in integer cents
)

// ActorKind identifies who performs a transition (docs/PLAN.md §4.1).
// Ownership ("customer (owner)", "restaurant (owner)") and the payment and
// assignment guards are checked transactionally by the service; the table
// records the role allowed to trigger each path.
type ActorKind string

// Actors from the transition table in docs/PLAN.md §4.1.
const (
	ActorCustomer   ActorKind = "customer"
	ActorRestaurant ActorKind = "restaurant"
	ActorRider      ActorKind = "rider"
	ActorAdmin      ActorKind = "admin"
	ActorSystem     ActorKind = "system"
)

// Trigger names the specific path in docs/PLAN.md §4.1. It is needed because
// the same (from, to, actor) can be reached by more than one system path, each
// with its own cancel reason.
type Trigger string

// Transition triggers from docs/PLAN.md §4.1.
const (
	TriggerPaymentSucceeded Trigger = "payment.succeeded"
	TriggerPaymentFailed    Trigger = "payment.failed"
	TriggerUnpaidExpiry     Trigger = "unpaid_expiry"
	TriggerCustomerCancel   Trigger = "customer_cancel"
	TriggerAdminCancel      Trigger = "admin_cancel"
	TriggerRestaurantReady  Trigger = "restaurant_ready"
	TriggerRiderPickup      Trigger = "rider_pickup"
	TriggerRiderDeliver     Trigger = "rider_deliver"
)

// Transition is one row of the order state-machine table in
// docs/PLAN.md §4.1. CancelReason is empty for every transition except those
// into CANCELLED.
type Transition struct {
	From         types.OrderStatus
	To           types.OrderStatus
	Actor        ActorKind
	Trigger      Trigger
	CancelReason types.CancelReason
}

// transitionTable is the single source of truth for legal order status
// changes (§4.1). DELIVERED and CANCELLED have no outgoing rows.
var transitionTable = []Transition{
	// From PLACED.
	{
		From:    types.StatusPlaced,
		To:      types.StatusAccepted,
		Actor:   ActorSystem,
		Trigger: TriggerPaymentSucceeded,
	},
	{
		From:         types.StatusPlaced,
		To:           types.StatusCancelled,
		Actor:        ActorCustomer,
		Trigger:      TriggerCustomerCancel,
		CancelReason: types.CancelCustomerRequest,
	},
	{
		From:         types.StatusPlaced,
		To:           types.StatusCancelled,
		Actor:        ActorSystem,
		Trigger:      TriggerPaymentFailed,
		CancelReason: types.CancelPaymentFailed,
	},
	{
		From:         types.StatusPlaced,
		To:           types.StatusCancelled,
		Actor:        ActorSystem,
		Trigger:      TriggerUnpaidExpiry,
		CancelReason: types.CancelPaymentTimeout,
	},

	// From ACCEPTED.
	{
		From:    types.StatusAccepted,
		To:      types.StatusReady,
		Actor:   ActorRestaurant,
		Trigger: TriggerRestaurantReady,
	},
	{
		From:         types.StatusAccepted,
		To:           types.StatusCancelled,
		Actor:        ActorCustomer,
		Trigger:      TriggerCustomerCancel,
		CancelReason: types.CancelCustomerRequest,
	},
	{
		From:         types.StatusAccepted,
		To:           types.StatusCancelled,
		Actor:        ActorAdmin,
		Trigger:      TriggerAdminCancel,
		CancelReason: types.CancelAdminRequest,
	},

	// From READY.
	{
		From:    types.StatusReady,
		To:      types.StatusPickedUp,
		Actor:   ActorRider,
		Trigger: TriggerRiderPickup,
	},
	{
		From:         types.StatusReady,
		To:           types.StatusCancelled,
		Actor:        ActorCustomer,
		Trigger:      TriggerCustomerCancel,
		CancelReason: types.CancelCustomerRequest,
	},
	{
		From:         types.StatusReady,
		To:           types.StatusCancelled,
		Actor:        ActorAdmin,
		Trigger:      TriggerAdminCancel,
		CancelReason: types.CancelAdminRequest,
	},

	// From PICKED_UP.
	{
		From:    types.StatusPickedUp,
		To:      types.StatusDelivered,
		Actor:   ActorRider,
		Trigger: TriggerRiderDeliver,
	},
	{
		From:         types.StatusPickedUp,
		To:           types.StatusCancelled,
		Actor:        ActorCustomer,
		Trigger:      TriggerCustomerCancel,
		CancelReason: types.CancelCustomerRequest,
	},
	{
		From:         types.StatusPickedUp,
		To:           types.StatusCancelled,
		Actor:        ActorAdmin,
		Trigger:      TriggerAdminCancel,
		CancelReason: types.CancelAdminRequest,
	},
}

// orderStore is the persistence contract used by Service. *Store satisfies it.
type orderStore interface {
	CreateOrder(ctx context.Context, params CreateOrderParams) (types.Order, bool, error)
	GetByID(ctx context.Context, id string) (types.Order, error)
	TransitionStatus(ctx context.Context, params TransitionParams) (types.Order, error)
	MarkReady(ctx context.Context, orderID, restaurantID string) (types.Order, error)
	RiderTransition(ctx context.Context, params RiderTransitionParams) (types.Order, error)
	CancelOrderWithDetails(ctx context.Context, params CancelOrderParams) (CancelOrderResult, error)
}

type trackingUpdater interface {
	UpdateOrderGeoStatus(ctx context.Context, orderID, status string) (bool, error)
	ClearOrderTracking(ctx context.Context, riderID, orderID string) error
}

// Service owns the order state machine and order workflows.
type Service struct {
	store          orderStore
	publisher      tracking.Publisher
	tracking       trackingUpdater
	paymentTimeout time.Duration
	clock          clock.Clock
}

// WithPublisher configures the post-commit tracking event publisher.
func (s *Service) WithPublisher(p tracking.Publisher) *Service {
	s.publisher = p
	return s
}

// WithTracking configures the post-commit Redis tracking-key updater.
func (s *Service) WithTracking(t trackingUpdater) *Service {
	s.tracking = t
	return s
}

// NewService returns a Service backed by store.
func NewService(store *Store) *Service {
	return newServiceWithStore(store)
}

func newServiceWithStore(store orderStore) *Service {
	return &Service{
		store:          store,
		paymentTimeout: defaultPaymentTimeout,
		clock:          clock.System{},
	}
}

// TransitionInput identifies a requested state-machine transition.
type TransitionInput struct {
	OrderID string
	From    types.OrderStatus
	To      types.OrderStatus
	Actor   ActorKind
	Trigger Trigger
}

// Transition validates (From, To, Actor, Trigger) against the transition table
// and then executes a conditional status update in Postgres. Invalid tuples
// fail with ErrIllegalTransition before the store is called.
//
// Higher-level workflows (T08 READY + dispatch_state, T11 payment webhook,
// T14 rider fence, T16 cancel + revocations/outbox) layer ownership and
// transactional side effects on top of Store.TransitionStatusTx.
func (s *Service) Transition(ctx context.Context, input TransitionInput) (types.Order, error) {
	tr, ok := FindTransition(input.From, input.To, input.Actor, input.Trigger)
	if !ok {
		return types.Order{}, fmt.Errorf("%w: %s -> %s by %s (%s)", ErrIllegalTransition, input.From, input.To, input.Actor, input.Trigger)
	}
	order, err := s.store.TransitionStatus(ctx, TransitionParams{
		OrderID:      input.OrderID,
		From:         tr.From,
		To:           tr.To,
		CancelReason: tr.CancelReason,
	})
	if err != nil {
		return types.Order{}, err
	}
	s.publishStatus(ctx, order)
	return order, nil
}

// MarkReady lets the owning restaurant transition an ACCEPTED order to READY
// and atomically upsert dispatch_state (docs/PLAN.md §8.2).
//
// Role, ownership, and transition-table checks are enforced here in the
// service before the write transaction, and re-enforced transactionally in
// Store.MarkReady under SELECT ... FOR UPDATE to guard against races.
func (s *Service) MarkReady(ctx context.Context, orderID string, actor ActorKind, actorID string) (types.Order, error) {
	if actor != ActorRestaurant {
		return types.Order{}, ErrForbidden
	}

	order, err := s.store.GetByID(ctx, orderID)
	if err != nil {
		return types.Order{}, err
	}
	if order.RestaurantID != actorID {
		return types.Order{}, ErrForbidden
	}
	if _, ok := FindTransition(order.Status, types.StatusReady, actor, TriggerRestaurantReady); !ok {
		return types.Order{}, fmt.Errorf("%w: %s -> %s by %s (%s)", ErrIllegalTransition, order.Status, types.StatusReady, actor, TriggerRestaurantReady)
	}

	updated, err := s.store.MarkReady(ctx, orderID, actorID)
	if err != nil {
		return types.Order{}, err
	}
	s.publishStatus(ctx, updated)
	return updated, nil
}

// MarkPickedUp lets the actively assigned rider transition a READY order to
// PICKED_UP through the transactional ownership fence (docs/PLAN.md §4.4).
func (s *Service) MarkPickedUp(ctx context.Context, orderID string, actor ActorKind, riderID, riderCityID string) (types.Order, error) {
	return s.transitionByRider(ctx, orderID, types.StatusReady, types.StatusPickedUp, TriggerRiderPickup, actor, riderID, riderCityID)
}

// MarkDelivered lets the actively assigned rider transition a PICKED_UP order
// to DELIVERED through the transactional ownership fence, completing the
// active assignment in the same transaction (docs/PLAN.md §4.3, §4.4).
func (s *Service) MarkDelivered(ctx context.Context, orderID string, actor ActorKind, riderID, riderCityID string) (types.Order, error) {
	return s.transitionByRider(ctx, orderID, types.StatusPickedUp, types.StatusDelivered, TriggerRiderDeliver, actor, riderID, riderCityID)
}

// CancelOrder lets the owning customer (at PLACED, ACCEPTED, READY, or
// PICKED_UP) or an admin (at ACCEPTED, READY, or PICKED_UP) cancel an order
// atomically with offer/assignment revocation and compensation outbox rows
// (docs/PLAN.md §4.1, §4.2, §8.6).
//
// Ownership and transition checks run inside Store.CancelOrder under the
// orders FOR UPDATE lock so concurrent transitions and cancellations see a
// consistent state without leaking status to unauthorized callers.
//
// AMBIGUITY: A12 (admin cancellation; see docs/ambiguous-not-focused.md).
// OUT-OF-BRIEF: A2 (cancellation compensation outbox; see docs/ambiguous-not-focused.md).
func (s *Service) CancelOrder(ctx context.Context, orderID string, actor ActorKind, actorID string) (types.Order, error) {
	if actor != ActorCustomer && actor != ActorAdmin {
		return types.Order{}, ErrForbidden
	}
	res, err := s.store.CancelOrderWithDetails(ctx, CancelOrderParams{
		OrderID: orderID,
		Actor:   actor,
		ActorID: actorID,
	})
	if err != nil {
		return types.Order{}, err
	}
	s.publishStatus(ctx, res.Order)
	if res.RevokedAssignment != nil {
		ra := res.RevokedAssignment
		s.clearOrderTracking(ctx, ra.RiderID, res.Order.ID)
		s.publishAssignment(ctx, res.Order.ID, ra.RiderID, types.AssignmentRevoked, &ra.ID, &ra.FencingToken, res.Order.UpdatedAt.UTC())
	}
	return res.Order, nil
}

func (s *Service) transitionByRider(
	ctx context.Context,
	orderID string,
	from, to types.OrderStatus,
	trigger Trigger,
	actor ActorKind,
	riderID, riderCityID string,
) (types.Order, error) {
	if actor != ActorRider {
		return types.Order{}, ErrForbidden
	}
	tr, ok := FindTransition(from, to, actor, trigger)
	if !ok {
		return types.Order{}, fmt.Errorf("%w: %s -> %s by %s (%s)", ErrIllegalTransition, from, to, actor, trigger)
	}
	order, err := s.store.RiderTransition(ctx, RiderTransitionParams{
		OrderID:     orderID,
		From:        tr.From,
		To:          tr.To,
		RiderID:     riderID,
		RiderCityID: riderCityID,
	})
	if err != nil {
		return types.Order{}, err
	}
	if to == types.StatusPickedUp {
		s.updateOrderGeoStatus(ctx, order.ID, string(types.StatusPickedUp))
		s.publishStatus(ctx, order)
	} else if to == types.StatusDelivered {
		s.clearOrderTracking(ctx, riderID, order.ID)
		s.publishStatus(ctx, order)
		token := order.FencingToken
		s.publishAssignment(ctx, order.ID, riderID, types.AssignmentCompleted, order.ActiveAssignmentID, &token, order.UpdatedAt.UTC())
	}
	return order, nil
}

func (s *Service) publishStatus(ctx context.Context, order types.Order) {
	if s.publisher == nil {
		return
	}
	var cancelReason *string
	if order.CancelReason != nil {
		str := string(*order.CancelReason)
		cancelReason = &str
	}
	ev, err := tracking.NewStatusEvent(tracking.StatusPayload{
		OrderID:      order.ID,
		Status:       string(order.Status),
		CancelReason: cancelReason,
		RiderID:      order.AssignedRiderID,
		At:           order.UpdatedAt.UTC(),
	})
	if err != nil {
		log.Printf("orders: build status event for order %s: %v", order.ID, err)
		return
	}
	pubCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), postCommitTimeout)
	defer cancel()
	if err := s.publisher.PublishEvent(pubCtx, order.ID, ev); err != nil {
		log.Printf("orders: publish status event for order %s: %v", order.ID, err)
	}
}

func (s *Service) publishAssignment(ctx context.Context, orderID, riderID string, status types.AssignmentStatus, assignmentID *string, fencingToken *int64, at time.Time) {
	if s.publisher == nil {
		return
	}
	rID := riderID
	ev, err := tracking.NewAssignmentEvent(tracking.AssignmentPayload{
		OrderID:      orderID,
		RiderID:      &rID,
		Status:       string(status),
		AssignmentID: assignmentID,
		FencingToken: fencingToken,
		At:           at,
	})
	if err != nil {
		log.Printf("orders: build assignment event for order %s: %v", orderID, err)
		return
	}
	pubCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), postCommitTimeout)
	defer cancel()
	if err := s.publisher.PublishEvent(pubCtx, orderID, ev); err != nil {
		log.Printf("orders: publish assignment event for order %s: %v", orderID, err)
	}
}

func (s *Service) updateOrderGeoStatus(ctx context.Context, orderID, status string) {
	if s.tracking == nil {
		return
	}
	updCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), postCommitTimeout)
	defer cancel()
	if _, err := s.tracking.UpdateOrderGeoStatus(updCtx, orderID, status); err != nil {
		log.Printf("orders: update ordergeo status for order %s: %v", orderID, err)
	}
}

func (s *Service) clearOrderTracking(ctx context.Context, riderID, orderID string) {
	if s.tracking == nil {
		return
	}
	clrCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), postCommitTimeout)
	defer cancel()
	if err := s.tracking.ClearOrderTracking(clrCtx, riderID, orderID); err != nil {
		log.Printf("orders: clear tracking for order %s rider %s: %v", orderID, riderID, err)
	}
}

// GetOrder loads an order by id and enforces the read authorization matrix
// (docs/PLAN.md §7 #6): owner customer, the order's restaurant, the actively
// assigned rider, or admin. Any other caller receives ErrForbidden.
//
// T14 decision: post-DELIVERED orders keep active-only assignment read access,
// so a rider whose assignment is COMPLETED receives ErrForbidden and cannot
// continue reading customer delivery details.
func (s *Service) GetOrder(ctx context.Context, orderID string, actor ActorKind, actorID string) (types.Order, error) {
	order, err := s.store.GetByID(ctx, orderID)
	if err != nil {
		return types.Order{}, err
	}
	if !canReadOrder(order, actor, actorID) {
		return types.Order{}, ErrForbidden
	}
	return order, nil
}

func canReadOrder(order types.Order, actor ActorKind, actorID string) bool {
	switch actor {
	case ActorAdmin:
		return true
	case ActorCustomer:
		return order.CustomerID == actorID
	case ActorRestaurant:
		return order.RestaurantID == actorID
	case ActorRider:
		return order.AssignedRiderID != nil && *order.AssignedRiderID == actorID
	default:
		return false
	}
}

// WithPaymentTimeout configures the payment deadline window for newly created
// orders. Non-positive durations are ignored.
func (s *Service) WithPaymentTimeout(d time.Duration) *Service {
	if d > 0 {
		s.paymentTimeout = d
	}
	return s
}

// WithClock configures the clock used when computing payment_due_at. A nil
// clock keeps the current clock.
func (s *Service) WithClock(clk clock.Clock) *Service {
	if clk != nil {
		s.clock = clk
	}
	return s
}

// CreateOrderItem is one line item of a create-order request.
type CreateOrderItem struct {
	ItemID *string
	Name   *string
	Qty    int
	Price  float64
}

// CreateOrderInput is the service-layer input for creating an order.
// DeliveryLat and DeliveryLng must already be normalized from the request body.
type CreateOrderInput struct {
	CustomerID     string
	CustomerCityID string
	IdempotencyKey string
	RestaurantID   string
	DeliveryLat    float64
	DeliveryLng    float64
	Items          []CreateOrderItem
	Total          *float64
}

// CreateOrderResult holds the created or replayed order. Created is true only
// on the first creation for (CustomerID, IdempotencyKey).
type CreateOrderResult struct {
	Order   types.Order
	Created bool
}

// CreateOrder validates input, computes the canonical request hash and total,
// and creates the order idempotently.
//
// AMBIGUITY: A11 (flexible request body and client-supplied total; see
// docs/ambiguous-not-focused.md).
func (s *Service) CreateOrder(ctx context.Context, input CreateOrderInput) (CreateOrderResult, error) {
	input.IdempotencyKey = strings.TrimSpace(input.IdempotencyKey)
	if err := validateCreateOrderInput(input); err != nil {
		return CreateOrderResult{}, err
	}

	normalizedItems := roundOrderItems(input.Items)
	total, err := computeOrderTotal(normalizedItems, input.Total)
	if err != nil {
		return CreateOrderResult{}, err
	}

	requestHash, err := hashCreateOrder(input)
	if err != nil {
		return CreateOrderResult{}, fmt.Errorf("orders: hash create request: %w", err)
	}

	timeout := s.paymentTimeout
	if timeout <= 0 {
		timeout = defaultPaymentTimeout
	}
	clk := s.clock
	if clk == nil {
		clk = clock.System{}
	}
	paymentDueAt := clk.Now().UTC().Add(timeout)

	order, created, err := s.store.CreateOrder(ctx, CreateOrderParams{
		CustomerID:     input.CustomerID,
		CustomerCityID: input.CustomerCityID,
		RestaurantID:   input.RestaurantID,
		IdempotencyKey: input.IdempotencyKey,
		RequestHash:    requestHash,
		Total:          total,
		DeliveryLat:    input.DeliveryLat,
		DeliveryLng:    input.DeliveryLng,
		PaymentDueAt:   paymentDueAt,
		Items:          normalizedItems,
	})
	if err != nil {
		return CreateOrderResult{}, err
	}
	return CreateOrderResult{Order: order, Created: created}, nil
}

func validateCreateOrderInput(input CreateOrderInput) error {
	if strings.TrimSpace(input.CustomerID) == "" {
		return fmt.Errorf("%w: customer_id is required", ErrValidation)
	}
	if strings.TrimSpace(input.CustomerCityID) == "" {
		return fmt.Errorf("%w: customer city is required", ErrValidation)
	}
	if input.IdempotencyKey == "" {
		return fmt.Errorf("%w: Idempotency-Key header is required", ErrValidation)
	}
	if strings.TrimSpace(input.RestaurantID) == "" {
		return fmt.Errorf("%w: restaurant_id is required", ErrValidation)
	}
	if math.IsNaN(input.DeliveryLat) || math.IsInf(input.DeliveryLat, 0) || input.DeliveryLat < -90 || input.DeliveryLat > 90 {
		return fmt.Errorf("%w: lat must be between -90 and 90", ErrValidation)
	}
	if math.IsNaN(input.DeliveryLng) || math.IsInf(input.DeliveryLng, 0) || input.DeliveryLng < -180 || input.DeliveryLng > 180 {
		return fmt.Errorf("%w: lng must be between -180 and 180", ErrValidation)
	}
	for i, item := range input.Items {
		if item.Qty <= 0 {
			return fmt.Errorf("%w: items[%d].qty must be greater than 0", ErrValidation, i)
		}
		if math.IsNaN(item.Price) || math.IsInf(item.Price, 0) || item.Price < 0 || item.Price > maxOrderAmount {
			return fmt.Errorf("%w: items[%d].price must be a finite non-negative amount", ErrValidation, i)
		}
	}
	if input.Total != nil {
		t := *input.Total
		if math.IsNaN(t) || math.IsInf(t, 0) || t < 0 || t > maxOrderAmount {
			return fmt.Errorf("%w: total must be a finite non-negative amount", ErrValidation)
		}
	}
	return nil
}

// roundOrderItems returns a copy of items with each unit price rounded to
// cents so stored order_items.unit_price (NUMERIC(12,2)) matches the exact
// unit price used by computeOrderTotal.
func roundOrderItems(items []CreateOrderItem) []CreateOrderItem {
	if len(items) == 0 {
		return nil
	}
	out := make([]CreateOrderItem, len(items))
	for i, item := range items {
		item.Price = roundCents(item.Price)
		out[i] = item
	}
	return out
}

// computeOrderTotal returns the client-supplied total if provided, otherwise
// sum(qty * rounded unit price) across items in integer cents, or 0 if there
// are no items. Rounding per item keeps total consistent with stored
// order_items.unit_price (NUMERIC(12,2)).
//
// AMBIGUITY: A11 (total may be supplied by client; see docs/ambiguous-not-focused.md).
func computeOrderTotal(items []CreateOrderItem, explicit *float64) (float64, error) {
	if explicit != nil {
		return roundCents(*explicit), nil
	}
	var totalCents int64
	for _, item := range items {
		priceCents := int64(math.Round(item.Price * 100))
		if priceCents > maxOrderCents {
			return 0, fmt.Errorf("%w: computed total exceeds maximum allowed amount", ErrValidation)
		}
		if priceCents > 0 && int64(item.Qty) > (maxOrderCents-totalCents)/priceCents {
			return 0, fmt.Errorf("%w: computed total exceeds maximum allowed amount", ErrValidation)
		}
		totalCents += int64(item.Qty) * priceCents
	}
	return float64(totalCents) / 100, nil
}

func roundCents(v float64) float64 {
	return math.Round(v*100) / 100
}

type canonicalOrderItem struct {
	ItemID *string `json:"item_id,omitempty"`
	Name   *string `json:"name,omitempty"`
	Qty    int     `json:"qty"`
	Price  string  `json:"price"`
}

type canonicalCreateOrder struct {
	RestaurantID string               `json:"restaurant_id"`
	DeliveryLat  string               `json:"delivery_lat"`
	DeliveryLng  string               `json:"delivery_lng"`
	Items        []canonicalOrderItem `json:"items"`
	Total        *string              `json:"total,omitempty"`
}

// hashCreateOrder hashes the normalized create-order input so equivalent
// representations (flat vs nested coordinates, reordered JSON keys, 10.5 vs
// 10.50) produce the same digest.
func hashCreateOrder(input CreateOrderInput) (string, error) {
	items := make([]canonicalOrderItem, len(input.Items))
	for i, item := range input.Items {
		items[i] = canonicalOrderItem{
			ItemID: item.ItemID,
			Name:   item.Name,
			Qty:    item.Qty,
			Price:  formatCanonicalFloat(item.Price),
		}
	}
	var total *string
	if input.Total != nil {
		s := formatCanonicalFloat(*input.Total)
		total = &s
	}
	payload, err := json.Marshal(canonicalCreateOrder{
		RestaurantID: strings.ToLower(strings.TrimSpace(input.RestaurantID)),
		DeliveryLat:  formatCanonicalFloat(input.DeliveryLat),
		DeliveryLng:  formatCanonicalFloat(input.DeliveryLng),
		Items:        items,
		Total:        total,
	})
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(payload)
	return hex.EncodeToString(sum[:]), nil
}

func formatCanonicalFloat(v float64) string {
	// Normalize -0 to 0 so both hash identically.
	if v == 0 {
		v = 0
	}
	return strconv.FormatFloat(v, 'f', -1, 64)
}

// TransitionsFrom returns the legal transitions leaving status. The returned
// slice is a copy and may be modified by the caller.
func TransitionsFrom(status types.OrderStatus) []Transition {
	var out []Transition
	for _, t := range transitionTable {
		if t.From == status {
			out = append(out, t)
		}
	}
	return out
}

// IsTerminal reports whether status has no outgoing transitions
// (DELIVERED and CANCELLED).
func IsTerminal(status types.OrderStatus) bool {
	return len(TransitionsFrom(status)) == 0
}

// IsLegalTransition reports whether at least one row of the table moves from
// from to to. Actor and trigger authorization is checked with FindTransition.
func IsLegalTransition(from, to types.OrderStatus) bool {
	for _, t := range transitionTable {
		if t.From == from && t.To == to {
			return true
		}
	}
	return false
}

// FindTransition looks up the exact (from, to, actor, trigger) row and returns
// it. ok is false when the combination is not in the transition table.
func FindTransition(from, to types.OrderStatus, actor ActorKind, trigger Trigger) (Transition, bool) {
	for _, t := range transitionTable {
		if t.From == from && t.To == to && t.Actor == actor && t.Trigger == trigger {
			return t, true
		}
	}
	return Transition{}, false
}
