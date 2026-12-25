package httpapi

import (
	"context"
	"encoding/base64"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jainprakhar845/tomato/internal/auth"
	"github.com/jainprakhar845/tomato/internal/platform/clock"
)

const testJWTSecret = "httpapi-test-secret"

var testTokenTime = time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)

// newTestAuthService returns a service backed by a fixed fake clock.
func newTestAuthService() *auth.Service {
	return auth.NewService(testJWTSecret, clock.NewFake(testTokenTime))
}

// issueTestToken signs a token that is valid for one hour from testTokenTime.
func issueTestToken(t *testing.T, svc *auth.Service, sub string, role auth.Role, city string) string {
	t.Helper()
	token, err := svc.Issue(sub, role, city, testTokenTime.Add(time.Hour))
	if err != nil {
		t.Fatalf("Issue(%s, %s): %v", sub, role, err)
	}
	return token
}

func TestProtectedRoute_WithoutValidBearerHeaderReturns401(t *testing.T) {
	tests := []struct {
		name   string
		header string
	}{
		{name: "no header", header: ""},
		{name: "wrong scheme", header: "Basic dXNlcjpwYXNz"},
		{name: "scheme without token", header: "Bearer"},
		{name: "scheme with empty token", header: "Bearer   "},
		{name: "token with whitespace", header: "Bearer one two"},
		{name: "garbage token", header: "Bearer not-a-jwt"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			router := NewRouter(newTestAuthService())
			called := false
			router.HandleProtected(http.MethodGet, "/api/protected", http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				called = true
				w.WriteHeader(http.StatusOK)
			}))

			rec := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodGet, "/api/protected", nil)
			if tt.header != "" {
				req.Header.Set("Authorization", tt.header)
			}

			router.ServeHTTP(rec, req)

			requireErrorEnvelope(t, rec, http.StatusUnauthorized, CodeUnauthorized)
			if called {
				t.Fatal("protected handler ran without a valid bearer token")
			}
		})
	}
}

func TestProtectedRoute_RejectsInvalidTokens(t *testing.T) {
	svc := newTestAuthService()
	valid := issueTestToken(t, svc, "actor-1", auth.RoleCustomer, "city-1")
	parts := strings.Split(valid, ".")

	otherPayload := base64.RawURLEncoding.EncodeToString([]byte(
		`{"sub":"attacker","role":"admin","city":"city-1","exp":` + int64String(testTokenTime.Add(time.Hour).Unix()) + `}`,
	))
	tampered := parts[0] + "." + otherPayload + "." + parts[2]

	otherSecret := auth.NewService("different-secret", clock.NewFake(testTokenTime))
	wrongSecret := issueTestToken(t, otherSecret, "actor-1", auth.RoleCustomer, "city-1")

	expiredSvc := auth.NewService(testJWTSecret, clock.NewFake(testTokenTime))
	expiredToken, err := expiredSvc.Issue("actor-1", auth.RoleCustomer, "city-1", testTokenTime.Add(-time.Second))
	if err != nil {
		t.Fatalf("Issue expired token: %v", err)
	}

	tests := []struct {
		name  string
		token string
	}{
		{name: "tampered payload", token: tampered},
		{name: "wrong secret", token: wrongSecret},
		{name: "expired token", token: expiredToken},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			router := NewRouter(svc)
			called := false
			router.HandleProtected(http.MethodGet, "/api/protected", http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				called = true
				w.WriteHeader(http.StatusOK)
			}))

			rec := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodGet, "/api/protected", nil)
			req.Header.Set("Authorization", "Bearer "+tt.token)

			router.ServeHTTP(rec, req)

			requireErrorEnvelope(t, rec, http.StatusUnauthorized, CodeUnauthorized)
			if called {
				t.Fatal("protected handler ran with an invalid token")
			}
		})
	}
}

func TestProtectedRoute_WithValidBearerHeaderReachesHandler(t *testing.T) {
	type ctxKey struct{}
	svc := newTestAuthService()

	tests := []struct {
		name     string
		token    string
		wantID   string
		wantRole auth.Role
		wantCity string
	}{
		{name: "customer", token: issueTestToken(t, svc, "cust-1", auth.RoleCustomer, "city-1"), wantID: "cust-1", wantRole: auth.RoleCustomer, wantCity: "city-1"},
		{name: "restaurant", token: issueTestToken(t, svc, "rest-1", auth.RoleRestaurant, "city-1"), wantID: "rest-1", wantRole: auth.RoleRestaurant, wantCity: "city-1"},
		{name: "rider", token: issueTestToken(t, svc, "rider-1", auth.RoleRider, "city-1"), wantID: "rider-1", wantRole: auth.RoleRider, wantCity: "city-1"},
		{name: "admin", token: issueTestToken(t, svc, auth.AdminSubjectID, auth.RoleAdmin, ""), wantID: auth.AdminSubjectID, wantRole: auth.RoleAdmin, wantCity: ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			router := NewRouter(svc)
			called := false
			router.HandleProtected(http.MethodGet, "/api/protected", http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				called = true
				if got := req.Context().Value(ctxKey{}); got != "preserved" {
					t.Errorf("context value = %v, want preserved", got)
				}
				p, ok := auth.PrincipalFromContext(req.Context())
				if !ok {
					t.Errorf("principal missing from request context")
				} else if p.ID != tt.wantID || p.Role != tt.wantRole || p.CityID != tt.wantCity {
					t.Errorf("principal = %+v, want id=%q role=%q city=%q", p, tt.wantID, tt.wantRole, tt.wantCity)
				}
				if req.Method != http.MethodGet {
					t.Errorf("method = %q, want GET", req.Method)
				}
				w.WriteHeader(http.StatusOK)
			}))

			rec := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodGet, "/api/protected", nil)
			req = req.WithContext(context.WithValue(req.Context(), ctxKey{}, "preserved"))
			req.Header.Set("Authorization", "Bearer "+tt.token)

			router.ServeHTTP(rec, req)

			if rec.Code != http.StatusOK {
				t.Fatalf("status = %d, want 200; body=%q", rec.Code, rec.Body.String())
			}
			if !called {
				t.Fatal("protected handler did not run with a valid bearer token")
			}
		})
	}
}

func TestProtectedRoute_BearerSchemeIsCaseInsensitive(t *testing.T) {
	svc := newTestAuthService()
	token := issueTestToken(t, svc, "cust-1", auth.RoleCustomer, "city-1")

	for _, header := range []string{"Bearer " + token, "bearer " + token, "BEARER " + token} {
		router := NewRouter(svc)
		called := false
		router.HandleProtected(http.MethodGet, "/api/protected", http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			called = true
			w.WriteHeader(http.StatusOK)
		}))

		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/api/protected", nil)
		req.Header.Set("Authorization", header)
		router.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK || !called {
			t.Fatalf("header scheme %q: status = %d, called = %v; body=%q", strings.Fields(header)[0], rec.Code, called, rec.Body.String())
		}
	}
}

func int64String(n int64) string {
	if n == 0 {
		return "0"
	}
	neg := n < 0
	if neg {
		n = -n
	}
	var buf [20]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	if neg {
		i--
		buf[i] = '-'
	}
	return string(buf[i:])
}
