// Package types holds the shared domain structs and enums used across the
// service and store layers. It contains no HTTP types and no database driver
// types (docs/PLAN.md §12).
package types

import "time"

// OrderStatus is one of the order states from docs/PLAN.md §4.
type OrderStatus string

// Order statuses. DELIVERED and CANCELLED are terminal.
const (
	StatusPlaced    OrderStatus = "PLACED"
	StatusAccepted  OrderStatus = "ACCEPTED"
	StatusReady     OrderStatus = "READY"
	StatusPickedUp  OrderStatus = "PICKED_UP"
	StatusDelivered OrderStatus = "DELIVERED"
	StatusCancelled OrderStatus = "CANCELLED"
)

// CancelReason is the reason recorded on a cancelled order (docs/PLAN.md §4.1).
type CancelReason string

// Cancel reasons from docs/PLAN.md §4.1 and the schema check constraint.
const (
	CancelCustomerRequest CancelReason = "CUSTOMER_REQUEST"
	CancelAdminRequest    CancelReason = "ADMIN_REQUEST"
	CancelPaymentTimeout  CancelReason = "PAYMENT_TIMEOUT"
	CancelPaymentFailed   CancelReason = "PAYMENT_FAILED"
)

// Order mirrors one row of the orders table (db/migrations/0001_core.sql).
// Nullable timestamps and ids use pointers; a nil CancelReason means the
// column is NULL. AssignedRiderID is not a column on orders: it is populated
// by joining the active assignment on read queries.
type Order struct {
	ID                 string
	CityID             string
	RestaurantID       string
	CustomerID         string
	IdempotencyKey     string
	RequestHash        string
	Status             OrderStatus
	CancelReason       *CancelReason
	Total              float64
	DeliveryLat        float64
	DeliveryLng        float64
	PaymentDueAt       time.Time
	FencingToken       int64
	ActiveAssignmentID *string
	AssignedRiderID    *string
	PlacedAt           time.Time
	AcceptedAt         *time.Time
	ReadyAt            *time.Time
	PickedUpAt         *time.Time
	DeliveredAt        *time.Time
	CancelledAt        *time.Time
	CreatedAt          time.Time
	UpdatedAt          time.Time
}

// OrderItem mirrors one row of the order_items table
// (db/migrations/0001_core.sql). ItemID and Name are nullable.
type OrderItem struct {
	OrderID   string
	Seq       int
	ItemID    *string
	Name      *string
	Qty       int
	UnitPrice float64
}
