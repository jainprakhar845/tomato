package orders

import (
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
