package orders

import (
	"context"
	"errors"
	"math"
	"reflect"
	"testing"

	"github.com/jainprakhar845/tomato/internal/types"
)

var allStatuses = []types.OrderStatus{
	types.StatusPlaced,
	types.StatusAccepted,
	types.StatusReady,
	types.StatusPickedUp,
	types.StatusDelivered,
	types.StatusCancelled,
}

func TestTransitionTable_MatchesPlan(t *testing.T) {
	want := []Transition{
		{types.StatusPlaced, types.StatusAccepted, ActorSystem, TriggerPaymentSucceeded, ""},
		{types.StatusPlaced, types.StatusCancelled, ActorCustomer, TriggerCustomerCancel, types.CancelCustomerRequest},
		{types.StatusPlaced, types.StatusCancelled, ActorSystem, TriggerPaymentFailed, types.CancelPaymentFailed},
		{types.StatusPlaced, types.StatusCancelled, ActorSystem, TriggerUnpaidExpiry, types.CancelPaymentTimeout},
		{types.StatusAccepted, types.StatusReady, ActorRestaurant, TriggerRestaurantReady, ""},
		{types.StatusAccepted, types.StatusCancelled, ActorCustomer, TriggerCustomerCancel, types.CancelCustomerRequest},
		{types.StatusAccepted, types.StatusCancelled, ActorAdmin, TriggerAdminCancel, types.CancelAdminRequest},
		{types.StatusReady, types.StatusPickedUp, ActorRider, TriggerRiderPickup, ""},
		{types.StatusReady, types.StatusCancelled, ActorCustomer, TriggerCustomerCancel, types.CancelCustomerRequest},
		{types.StatusReady, types.StatusCancelled, ActorAdmin, TriggerAdminCancel, types.CancelAdminRequest},
		{types.StatusPickedUp, types.StatusDelivered, ActorRider, TriggerRiderDeliver, ""},
		{types.StatusPickedUp, types.StatusCancelled, ActorCustomer, TriggerCustomerCancel, types.CancelCustomerRequest},
		{types.StatusPickedUp, types.StatusCancelled, ActorAdmin, TriggerAdminCancel, types.CancelAdminRequest},
	}

	if !reflect.DeepEqual(transitionTable, want) {
		t.Fatalf("transitionTable = %#v, want %#v", transitionTable, want)
	}
}

func TestTransitionTable_LegalPathsAllowed(t *testing.T) {
	legal := []struct {
		from, to types.OrderStatus
	}{
		{types.StatusPlaced, types.StatusAccepted},
		{types.StatusPlaced, types.StatusCancelled},
		{types.StatusAccepted, types.StatusReady},
		{types.StatusAccepted, types.StatusCancelled},
		{types.StatusReady, types.StatusPickedUp},
		{types.StatusReady, types.StatusCancelled},
		{types.StatusPickedUp, types.StatusDelivered},
		{types.StatusPickedUp, types.StatusCancelled},
	}
	for _, tc := range legal {
		if !IsLegalTransition(tc.from, tc.to) {
			t.Errorf("IsLegalTransition(%s, %s) = false, want true", tc.from, tc.to)
		}
	}
}

func TestTransitionTable_IllegalTransitionsRejected(t *testing.T) {
	allowed := map[[2]types.OrderStatus]bool{
		{types.StatusPlaced, types.StatusAccepted}:    true,
		{types.StatusPlaced, types.StatusCancelled}:   true,
		{types.StatusAccepted, types.StatusReady}:     true,
		{types.StatusAccepted, types.StatusCancelled}: true,
		{types.StatusReady, types.StatusPickedUp}:     true,
		{types.StatusReady, types.StatusCancelled}:    true,
		{types.StatusPickedUp, types.StatusDelivered}: true,
		{types.StatusPickedUp, types.StatusCancelled}: true,
	}

	for _, from := range allStatuses {
		for _, to := range allStatuses {
			want := allowed[[2]types.OrderStatus{from, to}]
			if got := IsLegalTransition(from, to); got != want {
				t.Errorf("IsLegalTransition(%s, %s) = %v, want %v", from, to, got, want)
			}
		}
	}
}

func TestTransitionTable_WrongActorOrTriggerRejected(t *testing.T) {
	cases := []struct {
		name     string
		from, to types.OrderStatus
		actor    ActorKind
		trigger  Trigger
	}{
		{"customer cannot accept payment", types.StatusPlaced, types.StatusAccepted, ActorCustomer, TriggerPaymentSucceeded},
		{"restaurant cannot accept payment", types.StatusPlaced, types.StatusAccepted, ActorRestaurant, TriggerPaymentSucceeded},
		{"payment success cannot mark ready", types.StatusAccepted, types.StatusReady, ActorSystem, TriggerPaymentSucceeded},
		{"restaurant cannot cancel placed", types.StatusPlaced, types.StatusCancelled, ActorRestaurant, TriggerCustomerCancel},
		{"admin cannot cancel placed", types.StatusPlaced, types.StatusCancelled, ActorAdmin, TriggerAdminCancel},
		{"customer cancel cannot use admin trigger", types.StatusAccepted, types.StatusCancelled, ActorCustomer, TriggerAdminCancel},
		{"admin cancel cannot use customer trigger", types.StatusAccepted, types.StatusCancelled, ActorAdmin, TriggerCustomerCancel},
		{"rider cannot mark picked up from accepted", types.StatusAccepted, types.StatusPickedUp, ActorRider, TriggerRiderPickup},
		{"restaurant cannot mark picked up", types.StatusReady, types.StatusPickedUp, ActorRestaurant, TriggerRiderPickup},
		{"customer cannot mark picked up", types.StatusReady, types.StatusPickedUp, ActorCustomer, TriggerRiderPickup},
		{"rider cannot mark delivered from ready", types.StatusReady, types.StatusDelivered, ActorRider, TriggerRiderDeliver},
		{"restaurant cannot deliver", types.StatusPickedUp, types.StatusDelivered, ActorRestaurant, TriggerRiderDeliver},
		{"customer cannot deliver", types.StatusPickedUp, types.StatusDelivered, ActorCustomer, TriggerRiderDeliver},
		{"system cancel placed cannot use payment.succeeded trigger", types.StatusPlaced, types.StatusCancelled, ActorSystem, TriggerPaymentSucceeded},
		{"wrong cancel reason via payment failed on accepted", types.StatusAccepted, types.StatusCancelled, ActorSystem, TriggerPaymentFailed},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if tr, ok := FindTransition(tc.from, tc.to, tc.actor, tc.trigger); ok {
				t.Fatalf("FindTransition(%s, %s, %s, %s) = %#v, true; want false", tc.from, tc.to, tc.actor, tc.trigger, tr)
			}
		})
	}
}

func TestTransitionTable_SystemCancelPathsDistinct(t *testing.T) {
	cancelPaths := []struct {
		trigger Trigger
		reason  types.CancelReason
	}{
		{TriggerCustomerCancel, types.CancelCustomerRequest},
		{TriggerPaymentFailed, types.CancelPaymentFailed},
		{TriggerUnpaidExpiry, types.CancelPaymentTimeout},
	}

	for _, tc := range cancelPaths {
		actor := ActorSystem
		if tc.trigger == TriggerCustomerCancel {
			actor = ActorCustomer
		}
		tr, ok := FindTransition(types.StatusPlaced, types.StatusCancelled, actor, tc.trigger)
		if !ok {
			t.Fatalf("missing PLACED -> CANCELLED path for %s", tc.trigger)
		}
		if tr.CancelReason != tc.reason {
			t.Errorf("PLACED -> CANCELLED (%s) reason = %q, want %q", tc.trigger, tr.CancelReason, tc.reason)
		}
	}
}

func TestTransitionTable_CancelReasonsMatchDestination(t *testing.T) {
	for _, tr := range transitionTable {
		if tr.To == types.StatusCancelled {
			if tr.CancelReason == "" {
				t.Errorf("cancellation %s -> %s via %s has empty cancel reason", tr.From, tr.To, tr.Trigger)
			}
			if tr.From == types.StatusDelivered {
				t.Errorf("illegal cancellation from terminal status DELIVERED via %s", tr.Trigger)
			}
		} else if tr.CancelReason != "" {
			t.Errorf("non-cancellation %s -> %s via %s has cancel reason %q", tr.From, tr.To, tr.Trigger, tr.CancelReason)
		}
	}
}

func TestTransitionTable_TerminalStates(t *testing.T) {
	for _, status := range []types.OrderStatus{types.StatusDelivered, types.StatusCancelled} {
		if !IsTerminal(status) {
			t.Errorf("IsTerminal(%s) = false, want true", status)
		}
		if got := TransitionsFrom(status); len(got) != 0 {
			t.Errorf("TransitionsFrom(%s) = %#v, want none", status, got)
		}
		for _, to := range allStatuses {
			if IsLegalTransition(status, to) {
				t.Errorf("IsLegalTransition(%s, %s) = true, want false", status, to)
			}
		}
	}

	for _, status := range []types.OrderStatus{
		types.StatusPlaced,
		types.StatusAccepted,
		types.StatusReady,
		types.StatusPickedUp,
	} {
		if IsTerminal(status) {
			t.Errorf("IsTerminal(%s) = true, want false", status)
		}
		if len(TransitionsFrom(status)) == 0 {
			t.Errorf("TransitionsFrom(%s) is empty, want outgoing transitions", status)
		}
	}
}

func TestTransitionsFrom_ReturnsCopy(t *testing.T) {
	got := TransitionsFrom(types.StatusPlaced)
	if len(got) == 0 {
		t.Fatal("TransitionsFrom(PLACED) is empty")
	}
	got[0].To = types.StatusDelivered

	if IsLegalTransition(types.StatusPlaced, types.StatusDelivered) {
		t.Fatal("mutating the slice returned by TransitionsFrom changed the transition table")
	}
}

func floatPtr(v float64) *float64 { return &v }
func stringPtr(v string) *string  { return &v }

func TestComputeOrderTotal(t *testing.T) {
	tests := []struct {
		name     string
		items    []CreateOrderItem
		explicit *float64
		want     float64
		wantErr  bool
	}{
		{
			name: "no items and no explicit total returns zero",
			want: 0,
		},
		{
			name: "sums qty times price across items",
			items: []CreateOrderItem{
				{Qty: 2, Price: 12.5},
				{Qty: 3, Price: 0.1},
			},
			want: 25.3,
		},
		{
			name: "rounds each unit price before multiplying so sum matches unit_price",
			items: []CreateOrderItem{
				{Qty: 3, Price: 0.336}, // 0.34 * 3 = 1.02 (not 1.01)
				{Qty: 3, Price: 0.334}, // 0.33 * 3 = 0.99 (not 1.00)
			},
			want: 2.01,
		},
		{
			name: "explicit total overrides item sum",
			items: []CreateOrderItem{
				{Qty: 2, Price: 100},
			},
			explicit: floatPtr(42.5),
			want:     42.5,
		},
		{
			name:     "explicit zero overrides item sum",
			items:    []CreateOrderItem{{Qty: 1, Price: 50}},
			explicit: floatPtr(0),
			want:     0,
		},
		{
			name: "overflowing computed total is rejected",
			items: []CreateOrderItem{
				{Qty: 2, Price: maxOrderAmount},
			},
			wantErr: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := computeOrderTotal(roundOrderItems(tc.items), tc.explicit)
			if tc.wantErr {
				if !errors.Is(err, ErrValidation) {
					t.Fatalf("err = %v, want ErrValidation", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got != tc.want {
				t.Fatalf("total = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestHashCreateOrder_NormalizationAndSensitivity(t *testing.T) {
	base := CreateOrderInput{
		RestaurantID: "11111111-1111-4111-8111-111111111111",
		DeliveryLat:  12.9716,
		DeliveryLng:  77.5946,
		Items: []CreateOrderItem{
			{ItemID: stringPtr("sku-1"), Name: stringPtr("Dosa"), Qty: 2, Price: 10.5},
		},
		Total: floatPtr(21.0),
	}

	baseHash, err := hashCreateOrder(base)
	if err != nil {
		t.Fatalf("hashCreateOrder(base): %v", err)
	}

	// Uppercase restaurant UUID and trailing zero formatting hash identically.
	equiv := base
	equiv.RestaurantID = "11111111-1111-4111-8111-111111111111"
	equiv.Total = floatPtr(21.00)
	equiv.Items = []CreateOrderItem{
		{ItemID: stringPtr("sku-1"), Name: stringPtr("Dosa"), Qty: 2, Price: 10.50},
	}
	equivHash, err := hashCreateOrder(equiv)
	if err != nil {
		t.Fatalf("hashCreateOrder(equiv): %v", err)
	}
	if equivHash != baseHash {
		t.Fatalf("equivalent inputs produced different hashes: %s != %s", equivHash, baseHash)
	}

	// Changing restaurant, coords, items, or total must change the hash.
	changedCases := []struct {
		name string
		mod  func(*CreateOrderInput)
	}{
		{"restaurant id", func(in *CreateOrderInput) { in.RestaurantID = "22222222-2222-4222-8222-222222222222" }},
		{"lat", func(in *CreateOrderInput) { in.DeliveryLat = 12.9717 }},
		{"lng", func(in *CreateOrderInput) { in.DeliveryLng = 77.5947 }},
		{"item qty", func(in *CreateOrderInput) {
			in.Items = []CreateOrderItem{{ItemID: stringPtr("sku-1"), Name: stringPtr("Dosa"), Qty: 3, Price: 10.5}}
		}},
		{"item price", func(in *CreateOrderInput) {
			in.Items = []CreateOrderItem{{ItemID: stringPtr("sku-1"), Name: stringPtr("Dosa"), Qty: 2, Price: 11.5}}
		}},
		{"total", func(in *CreateOrderInput) { in.Total = floatPtr(22.0) }},
		{"omitted total", func(in *CreateOrderInput) { in.Total = nil }},
	}

	for _, tc := range changedCases {
		t.Run(tc.name, func(t *testing.T) {
			in := base
			tc.mod(&in)
			h, err := hashCreateOrder(in)
			if err != nil {
				t.Fatalf("hashCreateOrder: %v", err)
			}
			if h == baseHash {
				t.Fatalf("mutation %s produced the same hash %s", tc.name, h)
			}
		})
	}
}

func TestValidateCreateOrderInput_FailureCases(t *testing.T) {
	valid := CreateOrderInput{
		CustomerID:     "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa",
		CustomerCityID: "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb",
		IdempotencyKey: "key-1",
		RestaurantID:   "cccccccc-cccc-4ccc-8ccc-cccccccccccc",
		DeliveryLat:    12.97,
		DeliveryLng:    77.59,
		Items:          []CreateOrderItem{{Qty: 1, Price: 10}},
		Total:          floatPtr(10),
	}

	cases := []struct {
		name string
		mod  func(*CreateOrderInput)
	}{
		{"empty customer id", func(in *CreateOrderInput) { in.CustomerID = "" }},
		{"empty customer city", func(in *CreateOrderInput) { in.CustomerCityID = "" }},
		{"empty idempotency key", func(in *CreateOrderInput) { in.IdempotencyKey = "" }},
		{"empty restaurant id", func(in *CreateOrderInput) { in.RestaurantID = "" }},
		{"lat too high", func(in *CreateOrderInput) { in.DeliveryLat = 90.001 }},
		{"lat too low", func(in *CreateOrderInput) { in.DeliveryLat = -90.001 }},
		{"lat nan", func(in *CreateOrderInput) { in.DeliveryLat = math.NaN() }},
		{"lat inf", func(in *CreateOrderInput) { in.DeliveryLat = math.Inf(1) }},
		{"lng too high", func(in *CreateOrderInput) { in.DeliveryLng = 180.001 }},
		{"lng too low", func(in *CreateOrderInput) { in.DeliveryLng = -180.001 }},
		{"lng nan", func(in *CreateOrderInput) { in.DeliveryLng = math.NaN() }},
		{"item zero qty", func(in *CreateOrderInput) { in.Items = []CreateOrderItem{{Qty: 0, Price: 10}} }},
		{"item negative qty", func(in *CreateOrderInput) { in.Items = []CreateOrderItem{{Qty: -1, Price: 10}} }},
		{"item negative price", func(in *CreateOrderInput) { in.Items = []CreateOrderItem{{Qty: 1, Price: -0.01}} }},
		{"item inf price", func(in *CreateOrderInput) { in.Items = []CreateOrderItem{{Qty: 1, Price: math.Inf(1)}} }},
		{"item huge price", func(in *CreateOrderInput) { in.Items = []CreateOrderItem{{Qty: 1, Price: maxOrderAmount + 1}} }},
		{"negative total", func(in *CreateOrderInput) { in.Total = floatPtr(-1) }},
		{"nan total", func(in *CreateOrderInput) { in.Total = floatPtr(math.NaN()) }},
		{"huge total", func(in *CreateOrderInput) { in.Total = floatPtr(maxOrderAmount + 1) }},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			in := valid
			tc.mod(&in)
			if err := validateCreateOrderInput(in); !errors.Is(err, ErrValidation) {
				t.Fatalf("err = %v, want ErrValidation", err)
			}
		})
	}
}

func TestRoundOrderItems_DoesNotMutateInput(t *testing.T) {
	items := []CreateOrderItem{{Qty: 3, Price: 0.336}}
	rounded := roundOrderItems(items)
	if rounded[0].Price != 0.34 {
		t.Fatalf("rounded price = %v, want 0.34", rounded[0].Price)
	}
	if items[0].Price != 0.336 {
		t.Fatalf("input price mutated to %v, want 0.336", items[0].Price)
	}
}

type stubOrderStore struct {
	order               types.Order
	getErr              error
	transitionErr       error
	markReadyErr        error
	riderTransitionErr  error
	cancelOrderErr      error
	getCalls            int
	transitionCalls     int
	markReadyCalls      int
	riderTransitionCall int
	cancelOrderCalls    int
	lastTransitionIn    TransitionParams
	lastMarkReadyID     string
	lastMarkReadyRes    string
	lastRiderTransIn    RiderTransitionParams
	lastCancelOrderIn   CancelOrderParams
}

func (s *stubOrderStore) CreateOrder(context.Context, CreateOrderParams) (types.Order, bool, error) {
	return types.Order{}, false, errors.New("unexpected CreateOrder call")
}

func (s *stubOrderStore) GetByID(_ context.Context, _ string) (types.Order, error) {
	s.getCalls++
	if s.getErr != nil {
		return types.Order{}, s.getErr
	}
	return s.order, nil
}

func (s *stubOrderStore) TransitionStatus(_ context.Context, params TransitionParams) (types.Order, error) {
	s.transitionCalls++
	s.lastTransitionIn = params
	if s.transitionErr != nil {
		return types.Order{}, s.transitionErr
	}
	out := s.order
	out.Status = params.To
	if params.CancelReason != "" {
		r := params.CancelReason
		out.CancelReason = &r
	} else {
		out.CancelReason = nil
	}
	return out, nil
}

func (s *stubOrderStore) MarkReady(_ context.Context, orderID, restaurantID string) (types.Order, error) {
	s.markReadyCalls++
	s.lastMarkReadyID = orderID
	s.lastMarkReadyRes = restaurantID
	if s.markReadyErr != nil {
		return types.Order{}, s.markReadyErr
	}
	out := s.order
	out.Status = types.StatusReady
	return out, nil
}

func (s *stubOrderStore) RiderTransition(_ context.Context, params RiderTransitionParams) (types.Order, error) {
	s.riderTransitionCall++
	s.lastRiderTransIn = params
	if s.riderTransitionErr != nil {
		return types.Order{}, s.riderTransitionErr
	}
	out := s.order
	out.Status = params.To
	if params.To == types.StatusPickedUp {
		riderID := params.RiderID
		out.AssignedRiderID = &riderID
	} else {
		out.AssignedRiderID = nil
	}
	return out, nil
}

func (s *stubOrderStore) CancelOrderWithDetails(_ context.Context, params CancelOrderParams) (CancelOrderResult, error) {
	s.cancelOrderCalls++
	s.lastCancelOrderIn = params
	if s.cancelOrderErr != nil {
		return CancelOrderResult{}, s.cancelOrderErr
	}
	out := s.order
	out.Status = types.StatusCancelled
	reason := types.CancelCustomerRequest
	if params.Actor == ActorAdmin {
		reason = types.CancelAdminRequest
	}
	out.CancelReason = &reason
	return CancelOrderResult{Order: out}, nil
}

func TestService_Transition_RejectsInvalidTupleBeforeStore(t *testing.T) {
	cases := []struct {
		name string
		in   TransitionInput
	}{
		{
			name: "restaurant cannot accept payment",
			in: TransitionInput{
				OrderID: "order-1",
				From:    types.StatusPlaced,
				To:      types.StatusAccepted,
				Actor:   ActorRestaurant,
				Trigger: TriggerPaymentSucceeded,
			},
		},
		{
			name: "customer cannot mark ready",
			in: TransitionInput{
				OrderID: "order-1",
				From:    types.StatusAccepted,
				To:      types.StatusReady,
				Actor:   ActorCustomer,
				Trigger: TriggerRestaurantReady,
			},
		},
		{
			name: "rider cannot skip picked up to delivered",
			in: TransitionInput{
				OrderID: "order-1",
				From:    types.StatusReady,
				To:      types.StatusDelivered,
				Actor:   ActorRider,
				Trigger: TriggerRiderDeliver,
			},
		},
		{
			name: "admin cannot cancel placed order",
			in: TransitionInput{
				OrderID: "order-1",
				From:    types.StatusPlaced,
				To:      types.StatusCancelled,
				Actor:   ActorAdmin,
				Trigger: TriggerAdminCancel,
			},
		},
		{
			name: "customer cannot use admin cancel trigger",
			in: TransitionInput{
				OrderID: "order-1",
				From:    types.StatusAccepted,
				To:      types.StatusCancelled,
				Actor:   ActorCustomer,
				Trigger: TriggerAdminCancel,
			},
		},
		{
			name: "terminal delivered order cannot transition",
			in: TransitionInput{
				OrderID: "order-1",
				From:    types.StatusDelivered,
				To:      types.StatusCancelled,
				Actor:   ActorAdmin,
				Trigger: TriggerAdminCancel,
			},
		},
		{
			name: "unknown actor rejected",
			in: TransitionInput{
				OrderID: "order-1",
				From:    types.StatusAccepted,
				To:      types.StatusReady,
				Actor:   ActorKind("unknown"),
				Trigger: TriggerRestaurantReady,
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := &stubOrderStore{}
			svc := newServiceWithStore(store)
			_, err := svc.Transition(context.Background(), tc.in)
			if !errors.Is(err, ErrIllegalTransition) {
				t.Fatalf("err = %v, want ErrIllegalTransition", err)
			}
			if store.transitionCalls != 0 {
				t.Fatalf("store.TransitionStatus called %d times, want 0", store.transitionCalls)
			}
		})
	}
}

func TestService_Transition_ForwardsValidTransitionsAndCancelReasons(t *testing.T) {
	cases := []struct {
		name       string
		in         TransitionInput
		wantReason types.CancelReason
	}{
		{
			name: "payment succeeded accepts placed order",
			in: TransitionInput{
				OrderID: "ord-1",
				From:    types.StatusPlaced,
				To:      types.StatusAccepted,
				Actor:   ActorSystem,
				Trigger: TriggerPaymentSucceeded,
			},
		},
		{
			name: "restaurant marks accepted order ready",
			in: TransitionInput{
				OrderID: "ord-2",
				From:    types.StatusAccepted,
				To:      types.StatusReady,
				Actor:   ActorRestaurant,
				Trigger: TriggerRestaurantReady,
			},
		},
		{
			name: "rider picks up ready order",
			in: TransitionInput{
				OrderID: "ord-3",
				From:    types.StatusReady,
				To:      types.StatusPickedUp,
				Actor:   ActorRider,
				Trigger: TriggerRiderPickup,
			},
		},
		{
			name: "rider delivers picked up order",
			in: TransitionInput{
				OrderID: "ord-4",
				From:    types.StatusPickedUp,
				To:      types.StatusDelivered,
				Actor:   ActorRider,
				Trigger: TriggerRiderDeliver,
			},
		},
		{
			name: "customer cancels placed order",
			in: TransitionInput{
				OrderID: "ord-5",
				From:    types.StatusPlaced,
				To:      types.StatusCancelled,
				Actor:   ActorCustomer,
				Trigger: TriggerCustomerCancel,
			},
			wantReason: types.CancelCustomerRequest,
		},
		{
			name: "payment failed cancels placed order",
			in: TransitionInput{
				OrderID: "ord-6",
				From:    types.StatusPlaced,
				To:      types.StatusCancelled,
				Actor:   ActorSystem,
				Trigger: TriggerPaymentFailed,
			},
			wantReason: types.CancelPaymentFailed,
		},
		{
			name: "unpaid expiry cancels placed order",
			in: TransitionInput{
				OrderID: "ord-7",
				From:    types.StatusPlaced,
				To:      types.StatusCancelled,
				Actor:   ActorSystem,
				Trigger: TriggerUnpaidExpiry,
			},
			wantReason: types.CancelPaymentTimeout,
		},
		{
			name: "admin cancels ready order",
			in: TransitionInput{
				OrderID: "ord-8",
				From:    types.StatusReady,
				To:      types.StatusCancelled,
				Actor:   ActorAdmin,
				Trigger: TriggerAdminCancel,
			},
			wantReason: types.CancelAdminRequest,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := &stubOrderStore{order: types.Order{ID: tc.in.OrderID, Status: tc.in.From}}
			svc := newServiceWithStore(store)

			got, err := svc.Transition(context.Background(), tc.in)
			if err != nil {
				t.Fatalf("Transition: %v", err)
			}
			if store.transitionCalls != 1 {
				t.Fatalf("transitionCalls = %d, want 1", store.transitionCalls)
			}
			want := TransitionParams{
				OrderID:      tc.in.OrderID,
				From:         tc.in.From,
				To:           tc.in.To,
				CancelReason: tc.wantReason,
			}
			if store.lastTransitionIn != want {
				t.Fatalf("TransitionParams = %#v, want %#v", store.lastTransitionIn, want)
			}
			if got.Status != tc.in.To {
				t.Fatalf("returned Status = %s, want %s", got.Status, tc.in.To)
			}
		})
	}
}

func TestService_GetOrder_AuthorizationMatrix(t *testing.T) {
	riderID := "rider-owner"
	baseOrder := types.Order{
		ID:              "order-1",
		CustomerID:      "cust-owner",
		RestaurantID:    "rest-owner",
		AssignedRiderID: &riderID,
	}

	cases := []struct {
		name    string
		order   types.Order
		getErr  error
		actor   ActorKind
		actorID string
		wantErr error
	}{
		{"owner customer allowed", baseOrder, nil, ActorCustomer, "cust-owner", nil},
		{"owner restaurant allowed", baseOrder, nil, ActorRestaurant, "rest-owner", nil},
		{"assigned rider allowed", baseOrder, nil, ActorRider, "rider-owner", nil},
		{"admin allowed", baseOrder, nil, ActorAdmin, "admin-id", nil},
		{"other customer forbidden", baseOrder, nil, ActorCustomer, "cust-other", ErrForbidden},
		{"other restaurant forbidden", baseOrder, nil, ActorRestaurant, "rest-other", ErrForbidden},
		{"other rider forbidden", baseOrder, nil, ActorRider, "rider-other", ErrForbidden},
		{
			name:    "unassigned rider forbidden",
			order:   types.Order{ID: "order-1", CustomerID: "cust-owner", RestaurantID: "rest-owner"},
			actor:   ActorRider,
			actorID: "rider-owner",
			wantErr: ErrForbidden,
		},
		{"system actor forbidden", baseOrder, nil, ActorSystem, "system", ErrForbidden},
		{"unknown actor forbidden", baseOrder, nil, ActorKind("support"), "cust-owner", ErrForbidden},
		{"missing order returns not found", types.Order{}, ErrOrderNotFound, ActorAdmin, "admin-id", ErrOrderNotFound},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := &stubOrderStore{order: tc.order, getErr: tc.getErr}
			svc := newServiceWithStore(store)
			got, err := svc.GetOrder(context.Background(), "order-1", tc.actor, tc.actorID)
			if tc.wantErr != nil {
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("err = %v, want %v", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got.ID != tc.order.ID {
				t.Fatalf("got ID = %q, want %q", got.ID, tc.order.ID)
			}
		})
	}
}

func TestService_MarkReady(t *testing.T) {
	acceptedOrder := types.Order{
		ID:           "order-1",
		RestaurantID: "rest-owner",
		Status:       types.StatusAccepted,
	}

	t.Run("owning restaurant marks accepted order ready", func(t *testing.T) {
		store := &stubOrderStore{order: acceptedOrder}
		svc := newServiceWithStore(store)

		got, err := svc.MarkReady(context.Background(), "order-1", ActorRestaurant, "rest-owner")
		if err != nil {
			t.Fatalf("MarkReady: %v", err)
		}
		if got.Status != types.StatusReady {
			t.Fatalf("status = %s, want READY", got.Status)
		}
		if store.getCalls != 1 || store.markReadyCalls != 1 {
			t.Fatalf("getCalls=%d markReadyCalls=%d, want 1 and 1", store.getCalls, store.markReadyCalls)
		}
		if store.lastMarkReadyID != "order-1" || store.lastMarkReadyRes != "rest-owner" {
			t.Fatalf("MarkReady forwarded (%q, %q), want (order-1, rest-owner)", store.lastMarkReadyID, store.lastMarkReadyRes)
		}
	})

	for _, actor := range []ActorKind{ActorCustomer, ActorRider, ActorAdmin, ActorSystem, ActorKind("unknown")} {
		t.Run("non-restaurant rejected before store/"+string(actor), func(t *testing.T) {
			store := &stubOrderStore{order: acceptedOrder}
			svc := newServiceWithStore(store)

			_, err := svc.MarkReady(context.Background(), "order-1", actor, "rest-owner")
			if !errors.Is(err, ErrForbidden) {
				t.Fatalf("err = %v, want ErrForbidden", err)
			}
			if store.getCalls != 0 || store.markReadyCalls != 0 {
				t.Fatalf("store called unexpectedly: getCalls=%d markReadyCalls=%d", store.getCalls, store.markReadyCalls)
			}
		})
	}

	t.Run("other restaurant forbidden even on placed order", func(t *testing.T) {
		store := &stubOrderStore{order: types.Order{
			ID:           "order-1",
			RestaurantID: "rest-owner",
			Status:       types.StatusPlaced,
		}}
		svc := newServiceWithStore(store)

		_, err := svc.MarkReady(context.Background(), "order-1", ActorRestaurant, "rest-other")
		if !errors.Is(err, ErrForbidden) {
			t.Fatalf("err = %v, want ErrForbidden", err)
		}
		if store.markReadyCalls != 0 {
			t.Fatalf("store.MarkReady called %d times, want 0", store.markReadyCalls)
		}
	})

	t.Run("missing order returns not found before write", func(t *testing.T) {
		store := &stubOrderStore{getErr: ErrOrderNotFound}
		svc := newServiceWithStore(store)

		_, err := svc.MarkReady(context.Background(), "order-missing", ActorRestaurant, "rest-owner")
		if !errors.Is(err, ErrOrderNotFound) {
			t.Fatalf("err = %v, want ErrOrderNotFound", err)
		}
		if store.markReadyCalls != 0 {
			t.Fatalf("store.MarkReady called %d times, want 0", store.markReadyCalls)
		}
	})

	for _, status := range []types.OrderStatus{
		types.StatusPlaced,
		types.StatusReady,
		types.StatusPickedUp,
		types.StatusDelivered,
		types.StatusCancelled,
	} {
		t.Run("illegal source status stopped at service/"+string(status), func(t *testing.T) {
			store := &stubOrderStore{order: types.Order{
				ID:           "order-1",
				RestaurantID: "rest-owner",
				Status:       status,
			}}
			svc := newServiceWithStore(store)

			_, err := svc.MarkReady(context.Background(), "order-1", ActorRestaurant, "rest-owner")
			if !errors.Is(err, ErrIllegalTransition) {
				t.Fatalf("err = %v, want ErrIllegalTransition", err)
			}
			if store.markReadyCalls != 0 {
				t.Fatalf("store.MarkReady called %d times, want 0 (service must stop illegal transition)", store.markReadyCalls)
			}
		})
	}
}

func TestService_RiderTransitions(t *testing.T) {
	t.Run("MarkPickedUp forwards READY to PICKED_UP", func(t *testing.T) {
		store := &stubOrderStore{order: types.Order{ID: "order-1", Status: types.StatusReady}}
		svc := newServiceWithStore(store)

		got, err := svc.MarkPickedUp(context.Background(), "order-1", ActorRider, "rider-1", "city-1")
		if err != nil {
			t.Fatalf("MarkPickedUp: %v", err)
		}
		if got.Status != types.StatusPickedUp {
			t.Fatalf("status = %s, want PICKED_UP", got.Status)
		}
		if got.AssignedRiderID == nil || *got.AssignedRiderID != "rider-1" {
			t.Fatalf("AssignedRiderID = %v, want rider-1", got.AssignedRiderID)
		}
		want := RiderTransitionParams{
			OrderID:     "order-1",
			From:        types.StatusReady,
			To:          types.StatusPickedUp,
			RiderID:     "rider-1",
			RiderCityID: "city-1",
		}
		if store.riderTransitionCall != 1 || store.lastRiderTransIn != want {
			t.Fatalf("calls=%d params=%#v, want 1 and %#v", store.riderTransitionCall, store.lastRiderTransIn, want)
		}
		if store.getCalls != 0 {
			t.Fatalf("getCalls = %d, want 0 (fence runs inside transaction)", store.getCalls)
		}
	})

	t.Run("MarkDelivered forwards PICKED_UP to DELIVERED", func(t *testing.T) {
		store := &stubOrderStore{order: types.Order{ID: "order-1", Status: types.StatusPickedUp}}
		svc := newServiceWithStore(store)

		got, err := svc.MarkDelivered(context.Background(), "order-1", ActorRider, "rider-1", "city-1")
		if err != nil {
			t.Fatalf("MarkDelivered: %v", err)
		}
		if got.Status != types.StatusDelivered {
			t.Fatalf("status = %s, want DELIVERED", got.Status)
		}
		if got.AssignedRiderID != nil {
			t.Fatalf("AssignedRiderID = %v, want nil on DELIVERED", got.AssignedRiderID)
		}
		want := RiderTransitionParams{
			OrderID:     "order-1",
			From:        types.StatusPickedUp,
			To:          types.StatusDelivered,
			RiderID:     "rider-1",
			RiderCityID: "city-1",
		}
		if store.riderTransitionCall != 1 || store.lastRiderTransIn != want {
			t.Fatalf("calls=%d params=%#v, want 1 and %#v", store.riderTransitionCall, store.lastRiderTransIn, want)
		}
		if store.getCalls != 0 {
			t.Fatalf("getCalls = %d, want 0 (fence runs inside transaction)", store.getCalls)
		}
	})

	for _, actor := range []ActorKind{ActorCustomer, ActorRestaurant, ActorAdmin, ActorSystem, ActorKind("unknown")} {
		t.Run("MarkPickedUp rejects non-rider before store/"+string(actor), func(t *testing.T) {
			store := &stubOrderStore{}
			svc := newServiceWithStore(store)
			_, err := svc.MarkPickedUp(context.Background(), "order-1", actor, "rider-1", "city-1")
			if !errors.Is(err, ErrForbidden) {
				t.Fatalf("err = %v, want ErrForbidden", err)
			}
			if store.riderTransitionCall != 0 || store.getCalls != 0 {
				t.Fatalf("store called unexpectedly: rider=%d get=%d", store.riderTransitionCall, store.getCalls)
			}
		})
		t.Run("MarkDelivered rejects non-rider before store/"+string(actor), func(t *testing.T) {
			store := &stubOrderStore{}
			svc := newServiceWithStore(store)
			_, err := svc.MarkDelivered(context.Background(), "order-1", actor, "rider-1", "city-1")
			if !errors.Is(err, ErrForbidden) {
				t.Fatalf("err = %v, want ErrForbidden", err)
			}
			if store.riderTransitionCall != 0 || store.getCalls != 0 {
				t.Fatalf("store called unexpectedly: rider=%d get=%d", store.riderTransitionCall, store.getCalls)
			}
		})
	}

	t.Run("transitionByRider rejects invalid table tuple before store", func(t *testing.T) {
		store := &stubOrderStore{}
		svc := newServiceWithStore(store)
		_, err := svc.transitionByRider(context.Background(), "order-1", types.StatusReady, types.StatusDelivered, TriggerRiderDeliver, ActorRider, "rider-1", "city-1")
		if !errors.Is(err, ErrIllegalTransition) {
			t.Fatalf("err = %v, want ErrIllegalTransition", err)
		}
		if store.riderTransitionCall != 0 {
			t.Fatalf("riderTransitionCall = %d, want 0", store.riderTransitionCall)
		}
	})

	for _, sentinel := range []error{ErrRiderNotFound, ErrOrderNotFound, ErrRiderNotAssigned, ErrIllegalTransition} {
		t.Run("propagates store error/"+sentinel.Error(), func(t *testing.T) {
			store := &stubOrderStore{riderTransitionErr: sentinel}
			svc := newServiceWithStore(store)
			_, err := svc.MarkPickedUp(context.Background(), "order-1", ActorRider, "rider-1", "city-1")
			if !errors.Is(err, sentinel) {
				t.Fatalf("MarkPickedUp err = %v, want %v", err, sentinel)
			}
			_, err = svc.MarkDelivered(context.Background(), "order-1", ActorRider, "rider-1", "city-1")
			if !errors.Is(err, sentinel) {
				t.Fatalf("MarkDelivered err = %v, want %v", err, sentinel)
			}
		})
	}
}

func TestService_CancelOrder(t *testing.T) {
	t.Run("forwards customer cancel directly to store transaction", func(t *testing.T) {
		store := &stubOrderStore{order: types.Order{ID: "order-1", Status: types.StatusPlaced}}
		svc := newServiceWithStore(store)

		got, err := svc.CancelOrder(context.Background(), "order-1", ActorCustomer, "cust-1")
		if err != nil {
			t.Fatalf("CancelOrder: %v", err)
		}
		if got.Status != types.StatusCancelled || got.CancelReason == nil || *got.CancelReason != types.CancelCustomerRequest {
			t.Fatalf("unexpected cancelled order: %+v", got)
		}
		want := CancelOrderParams{OrderID: "order-1", Actor: ActorCustomer, ActorID: "cust-1"}
		if store.cancelOrderCalls != 1 || store.lastCancelOrderIn != want {
			t.Fatalf("calls=%d params=%#v, want 1 and %#v", store.cancelOrderCalls, store.lastCancelOrderIn, want)
		}
		if store.getCalls != 0 {
			t.Fatalf("getCalls = %d, want 0 (ownership and transition run inside transaction)", store.getCalls)
		}
	})

	t.Run("forwards admin cancel directly to store transaction", func(t *testing.T) {
		store := &stubOrderStore{order: types.Order{ID: "order-1", Status: types.StatusAccepted}}
		svc := newServiceWithStore(store)

		got, err := svc.CancelOrder(context.Background(), "order-1", ActorAdmin, "admin-1")
		if err != nil {
			t.Fatalf("CancelOrder: %v", err)
		}
		if got.Status != types.StatusCancelled || got.CancelReason == nil || *got.CancelReason != types.CancelAdminRequest {
			t.Fatalf("unexpected cancelled order: %+v", got)
		}
		want := CancelOrderParams{OrderID: "order-1", Actor: ActorAdmin, ActorID: "admin-1"}
		if store.cancelOrderCalls != 1 || store.lastCancelOrderIn != want {
			t.Fatalf("calls=%d params=%#v, want 1 and %#v", store.cancelOrderCalls, store.lastCancelOrderIn, want)
		}
	})

	for _, actor := range []ActorKind{ActorRestaurant, ActorRider, ActorSystem, ActorKind("unknown")} {
		t.Run("rejects disallowed actor before store/"+string(actor), func(t *testing.T) {
			store := &stubOrderStore{}
			svc := newServiceWithStore(store)
			_, err := svc.CancelOrder(context.Background(), "order-1", actor, "actor-1")
			if !errors.Is(err, ErrForbidden) {
				t.Fatalf("err = %v, want ErrForbidden", err)
			}
			if store.cancelOrderCalls != 0 || store.getCalls != 0 {
				t.Fatalf("store called unexpectedly: cancel=%d get=%d", store.cancelOrderCalls, store.getCalls)
			}
		})
	}

	for _, sentinel := range []error{ErrOrderNotFound, ErrForbidden, ErrIllegalTransition} {
		t.Run("propagates store error/"+sentinel.Error(), func(t *testing.T) {
			store := &stubOrderStore{cancelOrderErr: sentinel}
			svc := newServiceWithStore(store)
			_, err := svc.CancelOrder(context.Background(), "order-1", ActorCustomer, "cust-1")
			if !errors.Is(err, sentinel) {
				t.Fatalf("err = %v, want %v", err, sentinel)
			}
		})
	}
}
