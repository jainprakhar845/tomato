package types

import "time"

// OfferStatus is one of the offer states from db/migrations/0002_offers_assignments.sql.
type OfferStatus string

// Offer statuses.
const (
	OfferOffered  OfferStatus = "OFFERED"
	OfferAccepted OfferStatus = "ACCEPTED"
	OfferExpired  OfferStatus = "EXPIRED"
	OfferRevoked  OfferStatus = "REVOKED"
)

// RevokeReason explains why an offer became REVOKED.
type RevokeReason string

// Offer revoke reasons from the schema CHECK constraint.
const (
	RevokeOrderCancelled RevokeReason = "ORDER_CANCELLED"
	RevokeCapacity       RevokeReason = "CAPACITY"
)

// AssignmentStatus is one of the assignment states from db/migrations/0002_offers_assignments.sql.
type AssignmentStatus string

// Assignment statuses.
const (
	AssignmentActive    AssignmentStatus = "ACTIVE"
	AssignmentCompleted AssignmentStatus = "COMPLETED"
	AssignmentRevoked   AssignmentStatus = "REVOKED"
)

// Offer mirrors one row of the offers table (db/migrations/0002_offers_assignments.sql).
type Offer struct {
	ID           string
	OrderID      string
	RiderID      string
	Status       OfferStatus
	RevokeReason *RevokeReason
	CreatedAt    time.Time
	ExpiresAt    time.Time
	AcceptedAt   *time.Time
	EndedAt      *time.Time
}

// RiderOfferSummary is the minimal view returned by GET /api/riders/:id/offers.
type RiderOfferSummary struct {
	OfferID string
	OrderID string
}

// Assignment mirrors one row of the assignments table (db/migrations/0002_offers_assignments.sql).
type Assignment struct {
	ID             string
	OrderID        string
	RiderID        string
	FencingToken   int64
	Status         AssignmentStatus
	LeaseExpiresAt time.Time
	CreatedAt      time.Time
	EndedAt        *time.Time
}
