package support

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode"

	"github.com/jainprakhar845/tomato/internal/auth"
	"github.com/jainprakhar845/tomato/internal/platform/clock"
	"github.com/jainprakhar845/tomato/internal/platform/redis"
	"github.com/jainprakhar845/tomato/internal/types"
)

// DefaultRiderOffline is the fallback freshness window when WithRiderOffline is
// not configured (PLAN §14).
const DefaultRiderOffline = redis.DefaultRiderPingTTL

// Delay reasons returned by get_delay_cause (PLAN §13 T22, A6).
//
// OUT-OF-BRIEF: A6 (deterministic delay classification; see docs/ambiguous-not-focused.md).
const (
	DelayNone                       = ""
	DelayPaymentPending             = "payment_pending"
	DelayKitchenSlow                = "kitchen_slow"
	DelayWaitingForRider            = "waiting_for_rider"
	DelayRiderOffline               = "rider_offline"
	DelayRiderUnreachablePostPickup = "rider_unreachable_post_pickup"
	DelayNotDelivered               = "not_delivered"
)

// Sentinel errors returned by Service.Ask for invalid requests or callers.
var (
	ErrValidation = errors.New("validation error")
	ErrForbidden  = errors.New("forbidden")
)

// RefKind distinguishes an order UUID from a caller-supplied idempotency key.
type RefKind string

const (
	RefUUID           RefKind = "UUID"
	RefIdempotencyKey RefKind = "IDEMPOTENCY_KEY"
)

// Intent is the closed, deterministic classification of a support question.
type Intent string

const (
	IntentWhereIsOrder Intent = "WHERE_IS_ORDER"
	IntentWhyLate      Intent = "WHY_LATE"
	IntentRiderContact Intent = "RIDER_CONTACT"
	IntentUnknown      Intent = "UNKNOWN"
)

// NormalizedQuery is the deterministic representation of a user request produced
// before any support tool runs.
type NormalizedQuery struct {
	OrderRef string
	RefKind  RefKind
	Intent   Intent
	Tokens   []string
}

// RiderPosition holds the last real rider position read from Redis pos:.
type RiderPosition struct {
	Lat float64
	Lng float64
	TS  int64
}

// AskInput carries the raw request fields for POST /api/support/ask.
type AskInput struct {
	OrderID  string
	Question string
}

// AskResult is the response payload for POST /api/support/ask.
type AskResult struct {
	Answer      string
	DelayReason string
}

// OrderStore is the read-only persistence interface used by support tools.
type OrderStore interface {
	GetOrderByID(ctx context.Context, orderID, customerID string) (OrderSnapshot, error)
	GetOrderByIdempotencyKey(ctx context.Context, key, customerID string) (OrderSnapshot, error)
	GetAssignment(ctx context.Context, assignmentID, orderID string) (AssignmentSnapshot, error)
}

// PositionReader reads a rider's last recorded position from Redis pos:.
type PositionReader interface {
	GetRiderPos(ctx context.Context, riderID string) (RiderPosition, bool, error)
}

// NewRedisPositionReader adapts redis.TrackingStore to PositionReader.
func NewRedisPositionReader(store *redis.TrackingStore) PositionReader {
	if store == nil {
		return nil
	}
	return redisPositionReader{store: store}
}

type redisPositionReader struct {
	store *redis.TrackingStore
}

func (r redisPositionReader) GetRiderPos(ctx context.Context, riderID string) (RiderPosition, bool, error) {
	pos, ok, err := r.store.GetRiderPos(ctx, riderID)
	if err != nil || !ok {
		return RiderPosition{}, false, err
	}
	return RiderPosition{Lat: pos.Lat, Lng: pos.Lng, TS: pos.TS}, true, nil
}

// Service runs the deterministic support tool pipeline (PLAN §7 #9, T22).
// Every answer is assembled strictly from tool outputs; no status or location
// is ever fabricated.
//
// OUT-OF-BRIEF: A5, A6 (see docs/ambiguous-not-focused.md).
type Service struct {
	store        OrderStore
	positions    PositionReader
	riderOffline time.Duration
	clock        clock.Clock
}

// NewService constructs a Service backed by store and positions.
func NewService(store OrderStore, positions PositionReader) *Service {
	return &Service{
		store:        store,
		positions:    positions,
		riderOffline: DefaultRiderOffline,
		clock:        clock.System{},
	}
}

// WithRiderOffline sets the ping-freshness window used to classify silent
// riders. Non-positive values keep the current duration.
func (s *Service) WithRiderOffline(d time.Duration) *Service {
	if d > 0 {
		s.riderOffline = d
	}
	return s
}

// WithClock overrides the clock used for freshness checks (for tests).
func (s *Service) WithClock(c clock.Clock) *Service {
	if c != nil {
		s.clock = c
	}
	return s
}

// Ask normalizes the request, executes the fixed tool pipeline scoped to
// caller, and renders an answer exclusively from the returned tool data.
func (s *Service) Ask(ctx context.Context, caller auth.Principal, in AskInput) (AskResult, error) {
	if s == nil || s.store == nil {
		return AskResult{}, errors.New("support: service store is nil")
	}
	if caller.Role != auth.RoleCustomer && caller.Role != auth.RoleAdmin {
		return AskResult{}, ErrForbidden
	}

	q, err := NormalizeQuery(in.OrderID, in.Question)
	if err != nil {
		return AskResult{}, err
	}

	// Tool 1: get_order (scoped to caller.ID for customers).
	order, err := s.getOrder(ctx, caller, q)
	if err != nil {
		if errors.Is(err, ErrOrderNotFound) {
			return AskResult{
				Answer:      fmt.Sprintf("No data found for order %s.", q.OrderRef),
				DelayReason: DelayNone,
			}, nil
		}
		if errors.Is(err, ErrAmbiguousIdempotencyKey) {
			return AskResult{
				Answer:      fmt.Sprintf("Multiple orders match idempotency key %s; please provide the order ID.", q.OrderRef),
				DelayReason: DelayNone,
			}, nil
		}
		return AskResult{}, err
	}

	// Tool 2: get_assignment (only when the order references an assignment).
	assignment, hasAssignment, err := s.getAssignment(ctx, order)
	if err != nil {
		return AskResult{}, err
	}

	// Tool 3: get_rider_position (only when an ACTIVE assignment exists).
	var (
		pos    RiderPosition
		hasPos bool
	)
	if hasAssignment && assignment.Status == "ACTIVE" {
		pos, hasPos, err = s.getRiderPosition(ctx, assignment.RiderID)
		if err != nil {
			return AskResult{}, err
		}
	}

	// Tool 4: get_delay_cause (pure classification over tool results).
	now := s.clock.Now().UTC()
	var activeAssign *AssignmentSnapshot
	if hasAssignment && assignment.Status == "ACTIVE" {
		activeAssign = &assignment
	}
	delayReason := s.getDelayCause(order, activeAssign, pos, hasPos, now)

	return AskResult{
		Answer:      formatAnswer(q.Intent, order, activeAssign, pos, hasPos, delayReason, now),
		DelayReason: delayReason,
	}, nil
}

// NormalizeQuery canonicalizes orderRef and question into a deterministic
// NormalizedQuery without touching storage or external services.
func NormalizeQuery(orderRef, question string) (NormalizedQuery, error) {
	ref := strings.TrimSpace(orderRef)
	if ref == "" {
		return NormalizedQuery{}, fmt.Errorf("%w: order_id is required", ErrValidation)
	}
	if strings.TrimSpace(question) == "" {
		return NormalizedQuery{}, fmt.Errorf("%w: question is required", ErrValidation)
	}

	kind := RefIdempotencyKey
	if isUUID(ref) {
		kind = RefUUID
		ref = strings.ToLower(ref)
	}

	tokens := tokenize(question)
	return NormalizedQuery{
		OrderRef: ref,
		RefKind:  kind,
		Intent:   classifyIntent(tokens),
		Tokens:   tokens,
	}, nil
}

var tokenAliases = map[string][]string{
	"wheres":  {"where", "is"},
	"whats":   {"what", "is"},
	"hows":    {"how", "is"},
	"cant":    {"cannot"},
	"doesnt":  {"does", "not"},
	"isnt":    {"is", "not"},
	"hasnt":   {"has", "not"},
	"havent":  {"have", "not"},
	"wasnt":   {"was", "not"},
	"werent":  {"were", "not"},
	"delayed": {"delay"},
}

func tokenize(question string) []string {
	var b strings.Builder
	b.Grow(len(question))
	for _, r := range strings.ToLower(question) {
		if r == '\'' || r == '’' {
			// Fold apostrophes so "where's" normalizes to "wheres" -> ["where", "is"].
			continue
		}
		if unicode.IsLetter(r) || unicode.IsDigit(r) {
			b.WriteRune(r)
		} else {
			b.WriteByte(' ')
		}
	}
	raw := strings.Fields(b.String())
	tokens := make([]string, 0, len(raw))
	for _, tok := range raw {
		if repl, ok := tokenAliases[tok]; ok {
			tokens = append(tokens, repl...)
			continue
		}
		tokens = append(tokens, tok)
	}
	return tokens
}

// classifyIntent maps normalized tokens to a single Intent using a strict,
// deterministic precedence order: WHY_LATE > RIDER_CONTACT > WHERE_IS_ORDER >
// UNKNOWN.
func classifyIntent(tokens []string) Intent {
	has := make(map[string]struct{}, len(tokens))
	for _, t := range tokens {
		has[t] = struct{}{}
	}
	any := func(words ...string) bool {
		for _, w := range words {
			if _, ok := has[w]; ok {
				return true
			}
		}
		return false
	}

	switch {
	case any("late", "delay", "slow", "long", "stuck", "why", "waiting", "eta"):
		return IntentWhyLate
	case any("phone", "call", "contact", "reach", "number", "driver", "rider"):
		return IntentRiderContact
	case any("where", "status", "track", "tracking", "update", "order"):
		return IntentWhereIsOrder
	default:
		return IntentUnknown
	}
}

func (s *Service) getOrder(ctx context.Context, caller auth.Principal, q NormalizedQuery) (OrderSnapshot, error) {
	customerID := ""
	if caller.Role == auth.RoleCustomer {
		customerID = caller.ID
	}
	if q.RefKind == RefUUID {
		return s.store.GetOrderByID(ctx, q.OrderRef, customerID)
	}
	return s.store.GetOrderByIdempotencyKey(ctx, q.OrderRef, customerID)
}

func (s *Service) getAssignment(ctx context.Context, order OrderSnapshot) (AssignmentSnapshot, bool, error) {
	if order.ActiveAssignmentID == nil || strings.TrimSpace(*order.ActiveAssignmentID) == "" {
		return AssignmentSnapshot{}, false, nil
	}
	a, err := s.store.GetAssignment(ctx, *order.ActiveAssignmentID, order.ID)
	if err != nil {
		if errors.Is(err, ErrOrderNotFound) {
			return AssignmentSnapshot{}, false, nil
		}
		return AssignmentSnapshot{}, false, err
	}
	return a, true, nil
}

func (s *Service) getRiderPosition(ctx context.Context, riderID string) (RiderPosition, bool, error) {
	if s.positions == nil {
		return RiderPosition{}, false, nil
	}
	return s.positions.GetRiderPos(ctx, riderID)
}

// getDelayCause classifies delay strictly from real order, assignment, and
// position data with no extra threshold env vars:
//   - DELIVERED / CANCELLED -> "" (terminal)
//   - PLACED -> payment_pending
//   - ACCEPTED -> kitchen_slow (accepted, not yet READY)
//   - READY: no active assignment -> waiting_for_rider; stale/missing pos ->
//     rider_offline; otherwise -> not_delivered
//   - PICKED_UP: stale/missing pos -> rider_unreachable_post_pickup; otherwise
//     -> not_delivered
func (s *Service) getDelayCause(
	order OrderSnapshot,
	activeAssign *AssignmentSnapshot,
	pos RiderPosition,
	hasPos bool,
	now time.Time,
) string {
	switch order.Status {
	case types.StatusDelivered, types.StatusCancelled:
		return DelayNone
	case types.StatusPlaced:
		return DelayPaymentPending
	case types.StatusAccepted:
		return DelayKitchenSlow
	case types.StatusReady:
		if activeAssign == nil {
			return DelayWaitingForRider
		}
		if !s.isPositionFresh(pos, hasPos, now) {
			return DelayRiderOffline
		}
		return DelayNotDelivered
	case types.StatusPickedUp:
		if !s.isPositionFresh(pos, hasPos, now) {
			return DelayRiderUnreachablePostPickup
		}
		return DelayNotDelivered
	default:
		return DelayNone
	}
}

func (s *Service) isPositionFresh(pos RiderPosition, hasPos bool, now time.Time) bool {
	if !hasPos {
		return false
	}
	ageMs := now.UnixMilli() - pos.TS
	return ageMs <= s.riderOffline.Milliseconds()
}

func formatAnswer(
	intent Intent,
	order OrderSnapshot,
	activeAssign *AssignmentSnapshot,
	pos RiderPosition,
	hasPos bool,
	delayReason string,
	now time.Time,
) string {
	parts := make([]string, 0, 5)
	parts = append(parts, formatOrderSummary(order))

	if activeAssign != nil && order.Status != types.StatusDelivered && order.Status != types.StatusCancelled {
		parts = append(parts, fmt.Sprintf("Assigned rider: %s.", activeAssign.RiderID))
		// OUT-OF-BRIEF: A5 (show rider phone on PICKED_UP or explicit rider-contact questions, never after DELIVERED/CANCELLED).
		if activeAssign.RiderPhone != nil && strings.TrimSpace(*activeAssign.RiderPhone) != "" &&
			(order.Status == types.StatusPickedUp || intent == IntentRiderContact) {
			parts = append(parts, fmt.Sprintf("Rider phone: %s.", strings.TrimSpace(*activeAssign.RiderPhone)))
		}
		if hasPos {
			ageSec := max(int64(0), (now.UnixMilli()-pos.TS)/1000)
			parts = append(parts, fmt.Sprintf("Last rider location: %.6f, %.6f (reported %ds ago).", pos.Lat, pos.Lng, ageSec))
		} else {
			parts = append(parts, "No rider location data is available yet.")
		}
	}

	if delayReason != DelayNone {
		parts = append(parts, fmt.Sprintf("Delay reason: %s (%s).", delayReason, delayDescription(delayReason)))
	} else if intent == IntentWhyLate {
		parts = append(parts, "No delay reason applies because the order is in a terminal state.")
	}

	if intent == IntentUnknown {
		parts = append(parts, "Supported questions include \"where is my order?\" and \"why is it late?\".")
	}

	return strings.Join(parts, " ")
}

func formatOrderSummary(order OrderSnapshot) string {
	switch order.Status {
	case types.StatusPlaced:
		return fmt.Sprintf("Order %s is PLACED (placed at %s), awaiting payment.", order.ID, fmtTime(order.PlacedAt))
	case types.StatusAccepted:
		if order.AcceptedAt != nil {
			return fmt.Sprintf("Order %s is ACCEPTED (accepted at %s) and not yet ready.", order.ID, fmtTime(*order.AcceptedAt))
		}
		return fmt.Sprintf("Order %s is ACCEPTED and not yet ready.", order.ID)
	case types.StatusReady:
		if order.ReadyAt != nil {
			return fmt.Sprintf("Order %s is READY (ready at %s).", order.ID, fmtTime(*order.ReadyAt))
		}
		return fmt.Sprintf("Order %s is READY.", order.ID)
	case types.StatusPickedUp:
		if order.PickedUpAt != nil {
			return fmt.Sprintf("Order %s is PICKED_UP (picked up at %s).", order.ID, fmtTime(*order.PickedUpAt))
		}
		return fmt.Sprintf("Order %s is PICKED_UP.", order.ID)
	case types.StatusDelivered:
		if order.DeliveredAt != nil {
			return fmt.Sprintf("Order %s is DELIVERED (delivered at %s).", order.ID, fmtTime(*order.DeliveredAt))
		}
		return fmt.Sprintf("Order %s is DELIVERED.", order.ID)
	case types.StatusCancelled:
		reason := ""
		if order.CancelReason != nil && *order.CancelReason != "" {
			reason = fmt.Sprintf(" (reason: %s)", *order.CancelReason)
		}
		if order.CancelledAt != nil {
			return fmt.Sprintf("Order %s is CANCELLED at %s%s.", order.ID, fmtTime(*order.CancelledAt), reason)
		}
		return fmt.Sprintf("Order %s is CANCELLED%s.", order.ID, reason)
	default:
		return fmt.Sprintf("Order %s status is %s.", order.ID, order.Status)
	}
}

func delayDescription(reason string) string {
	switch reason {
	case DelayPaymentPending:
		return "order is placed and waiting for payment confirmation"
	case DelayKitchenSlow:
		return "order has been accepted and is not yet ready"
	case DelayWaitingForRider:
		return "order is ready with no accepted rider assignment"
	case DelayRiderOffline:
		return "assigned rider has not sent a recent location ping"
	case DelayRiderUnreachablePostPickup:
		return "order is picked up and the rider has not sent a recent location ping"
	case DelayNotDelivered:
		return "order is not delivered yet"
	default:
		return ""
	}
}

func fmtTime(t time.Time) string {
	return t.UTC().Format(time.RFC3339)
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
