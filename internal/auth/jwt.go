// Package auth implements the hand-rolled HS256 JWT, the authenticated
// principal and the role definitions from docs/PLAN.md §7.
//
// Every role, including admin, authenticates with a JWT. There is no static
// admin token and no refresh-token mechanism: expired tokens are re-minted
// through the eval routes (A13). The admin JWT is valid only for the single
// fixed subject AdminSubjectID.
//
// It contains no HTTP types and no storage access: the HTTP middleware in
// internal/httpapi adapts these primitives to requests and the standard error
// envelope.
package auth

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jainprakhar845/tomato/internal/platform/clock"
)

// Role is one of the caller roles from the brief.
type Role string

// Roles from docs/BRIEF.md and docs/PLAN.md §7.
const (
	RoleCustomer   Role = "customer"
	RoleRestaurant Role = "restaurant"
	RoleRider      Role = "rider"
	RoleAdmin      Role = "admin"
)

// AdminSubjectID is the fixed subject of the single admin actor. An admin JWT
// is issued and accepted only with this sub (PLAN §7 #13, A13).
const AdminSubjectID = "a0000000-0000-4000-8000-000000000001"

// Token lifetimes of the signed JWTs. There is no refresh-token mechanism: an
// expired token is re-minted through the eval routes. The admin token is
// deliberately longer-lived than the actor tokens because admin flows have no
// other way to renew it (PLAN §7, A13).
const (
	ActorTokenTTL = 24 * time.Hour
	AdminTokenTTL = 48 * time.Hour
)

// JWT signing errors. Callers map every one of them to 401 UNAUTHORIZED.
var (
	ErrMalformedToken   = errors.New("malformed token")
	ErrInvalidSignature = errors.New("invalid token signature")
	ErrTokenExpired     = errors.New("token expired")
	ErrInvalidClaims    = errors.New("invalid token claims")
)

// Principal is the authenticated caller derived from a bearer token.
type Principal struct {
	// ID is the token subject: the actor UUID for the JWT roles. For an admin
	// JWT it is the fixed AdminSubjectID.
	ID     string
	Role   Role
	CityID string
}

// HasRole reports whether p has one of the given roles.
func (p Principal) HasRole(roles ...Role) bool {
	for _, r := range roles {
		if p.Role == r {
			return true
		}
	}
	return false
}

type principalKey struct{}

// WithPrincipal returns a copy of ctx carrying p.
func WithPrincipal(ctx context.Context, p Principal) context.Context {
	return context.WithValue(ctx, principalKey{}, p)
}

// PrincipalFromContext returns the authenticated principal stored in ctx.
func PrincipalFromContext(ctx context.Context) (Principal, bool) {
	p, ok := ctx.Value(principalKey{}).(Principal)
	return p, ok
}

// Service issues and verifies bearer tokens. It is safe for concurrent use.
type Service struct {
	secret []byte
	clock  clock.Clock
}

// NewService builds a Service. secret is JWT_SECRET. A nil clock uses the
// system wall clock.
func NewService(secret string, clk clock.Clock) *Service {
	if clk == nil {
		clk = clock.System{}
	}
	return &Service{
		secret: []byte(secret),
		clock:  clk,
	}
}

type jwtHeader struct {
	Alg string `json:"alg"`
	Typ string `json:"typ"`
}

type jwtClaims struct {
	Sub  string `json:"sub"`
	Role string `json:"role"`
	City string `json:"city"`
	Exp  int64  `json:"exp"`
}

// Issue signs a JWT for any of the four roles. Every role, including admin,
// authenticates with a JWT (PLAN §7, A13).
//
// sub is required for every role. An admin JWT must have sub AdminSubjectID and
// an empty city; the other roles require a non-empty city.
func (s *Service) Issue(sub string, role Role, city string, exp time.Time) (string, error) {
	if err := validateClaims(sub, role, city); err != nil {
		return "", err
	}
	if exp.IsZero() {
		return "", fmt.Errorf("%w: exp is required", ErrInvalidClaims)
	}

	headerJSON, err := json.Marshal(jwtHeader{Alg: "HS256", Typ: "JWT"})
	if err != nil {
		return "", fmt.Errorf("encode jwt header: %w", err)
	}
	payloadJSON, err := json.Marshal(jwtClaims{
		Sub:  sub,
		Role: string(role),
		City: city,
		Exp:  exp.Unix(),
	})
	if err != nil {
		return "", fmt.Errorf("encode jwt claims: %w", err)
	}

	signingInput := base64.RawURLEncoding.EncodeToString(headerJSON) + "." +
		base64.RawURLEncoding.EncodeToString(payloadJSON)
	signature := s.sign(signingInput)
	return signingInput + "." + base64.RawURLEncoding.EncodeToString(signature), nil
}

// Authenticate verifies a bearer token and returns the principal it names.
//
// The token must be a valid HS256 JWT with the required claims and an unexpired
// exp. Every role, including admin, is a valid JWT role. An admin JWT is
// accepted only with sub AdminSubjectID and an empty city; every other role
// requires a non-empty city.
func (s *Service) Authenticate(token string) (Principal, error) {
	parts := strings.Split(token, ".")
	if len(parts) != 3 || parts[0] == "" || parts[1] == "" || parts[2] == "" {
		return Principal{}, fmt.Errorf("%w: expected three non-empty segments", ErrMalformedToken)
	}

	headerBytes, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		return Principal{}, fmt.Errorf("%w: header is not base64url", ErrMalformedToken)
	}
	var header jwtHeader
	if err := json.Unmarshal(headerBytes, &header); err != nil {
		return Principal{}, fmt.Errorf("%w: header is not JSON", ErrMalformedToken)
	}
	if header.Alg != "HS256" {
		return Principal{}, fmt.Errorf("%w: unsupported alg %q", ErrMalformedToken, header.Alg)
	}

	signature, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil {
		return Principal{}, fmt.Errorf("%w: signature is not base64url", ErrMalformedToken)
	}
	expected := s.sign(parts[0] + "." + parts[1])
	if !hmac.Equal(signature, expected) {
		return Principal{}, ErrInvalidSignature
	}

	payloadBytes, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return Principal{}, fmt.Errorf("%w: payload is not base64url", ErrMalformedToken)
	}
	var rawClaims struct {
		Sub  string `json:"sub"`
		Role string `json:"role"`
		City string `json:"city"`
		Exp  *int64 `json:"exp"`
	}
	if err := json.Unmarshal(payloadBytes, &rawClaims); err != nil {
		return Principal{}, fmt.Errorf("%w: payload is not JSON", ErrMalformedToken)
	}
	if rawClaims.Exp == nil {
		return Principal{}, fmt.Errorf("%w: exp is required", ErrInvalidClaims)
	}
	role := Role(rawClaims.Role)
	if err := validateClaims(rawClaims.Sub, role, rawClaims.City); err != nil {
		return Principal{}, err
	}
	if s.clock.Now().Unix() >= *rawClaims.Exp {
		return Principal{}, ErrTokenExpired
	}

	return Principal{
		ID:     rawClaims.Sub,
		Role:   role,
		CityID: rawClaims.City,
	}, nil
}

func (s *Service) sign(signingInput string) []byte {
	mac := hmac.New(sha256.New, s.secret)
	_, _ = mac.Write([]byte(signingInput))
	return mac.Sum(nil)
}

// validateClaims checks the subject, role and city rules shared by Issue and
// Authenticate. An admin JWT is valid only for the single admin subject and
// carries no city; the other roles require a city.
func validateClaims(sub string, role Role, city string) error {
	if sub == "" {
		return fmt.Errorf("%w: sub is required", ErrInvalidClaims)
	}
	if !isValidRole(role) {
		return fmt.Errorf("%w: role %q is not a valid JWT role", ErrInvalidClaims, role)
	}
	if role == RoleAdmin {
		if sub != AdminSubjectID {
			return fmt.Errorf("%w: admin sub must be %s", ErrInvalidClaims, AdminSubjectID)
		}
		if city != "" {
			return fmt.Errorf("%w: admin city must be empty", ErrInvalidClaims)
		}
		return nil
	}
	if city == "" {
		return fmt.Errorf("%w: city is required", ErrInvalidClaims)
	}
	return nil
}

func isValidRole(role Role) bool {
	switch role {
	case RoleCustomer, RoleRestaurant, RoleRider, RoleAdmin:
		return true
	default:
		return false
	}
}
