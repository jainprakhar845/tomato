package httpapi

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/jainprakhar845/tomato/internal/auth"
)

// routeFamilies covers every role-guarded route family from PLAN §7: a
// customer-only route, a restaurant-only route, a rider-only route, an
// admin-only route and a route open to any authenticated role.
type routeFamily struct {
	name    string
	path    string
	roles   []auth.Role
	allowed []auth.Role
	denied  []auth.Role
}

func testRouteFamilies() []routeFamily {
	return []routeFamily{
		{
			name:    "customer-only route family",
			path:    "/api/orders",
			roles:   []auth.Role{auth.RoleCustomer},
			allowed: []auth.Role{auth.RoleCustomer},
			denied:  []auth.Role{auth.RoleRestaurant, auth.RoleRider, auth.RoleAdmin},
		},
		{
			name:    "restaurant-only route family",
			path:    "/api/restaurant/orders/ready",
			roles:   []auth.Role{auth.RoleRestaurant},
			allowed: []auth.Role{auth.RoleRestaurant},
			denied:  []auth.Role{auth.RoleCustomer, auth.RoleRider, auth.RoleAdmin},
		},
		{
			name:    "rider-only route family",
			path:    "/api/riders/location",
			roles:   []auth.Role{auth.RoleRider},
			allowed: []auth.Role{auth.RoleRider},
			denied:  []auth.Role{auth.RoleCustomer, auth.RoleRestaurant, auth.RoleAdmin},
		},
		{
			name:    "admin-only route family",
			path:    "/api/admin/orders/cancel",
			roles:   []auth.Role{auth.RoleAdmin},
			allowed: []auth.Role{auth.RoleAdmin},
			denied:  []auth.Role{auth.RoleCustomer, auth.RoleRestaurant, auth.RoleRider},
		},
		{
			name:    "any-authenticated route family",
			path:    "/api/orders/123",
			roles:   nil,
			allowed: []auth.Role{auth.RoleCustomer, auth.RoleRestaurant, auth.RoleRider, auth.RoleAdmin},
			denied:  nil,
		},
	}
}

func newFamilyRouter(svc *auth.Service) *Router {
	router := NewRouter(svc)
	for _, f := range testRouteFamilies() {
		path := f.path
		h := http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			p, ok := auth.PrincipalFromContext(req.Context())
			if !ok {
				http.Error(w, "principal missing", http.StatusInternalServerError)
				return
			}
			_, _ = fmt.Fprintf(w, "%s|%s|%s", p.ID, p.Role, p.CityID)
		})
		if len(f.roles) == 0 {
			router.HandleProtected(http.MethodGet, path, h)
		} else {
			router.HandleRole(http.MethodGet, path, h, f.roles...)
		}
	}
	return router
}

func TestRoleRoutes_WithoutTokenReturn401ForEveryFamily(t *testing.T) {
	router := newFamilyRouter(newTestAuthService())

	for _, f := range testRouteFamilies() {
		t.Run(f.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodGet, f.path, nil)
			router.ServeHTTP(rec, req)

			requireErrorEnvelope(t, rec, http.StatusUnauthorized, CodeUnauthorized)
		})
	}
}

func TestRoleRoutes_WithInvalidTokenReturn401ForEveryFamily(t *testing.T) {
	svc := newTestAuthService()
	router := newFamilyRouter(svc)

	for _, f := range testRouteFamilies() {
		t.Run(f.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodGet, f.path, nil)
			req.Header.Set("Authorization", "Bearer not-a-valid-token")
			router.ServeHTTP(rec, req)

			requireErrorEnvelope(t, rec, http.StatusUnauthorized, CodeUnauthorized)
		})
	}
}

func TestRoleRoutes_WrongRoleReturns403ForEveryFamily(t *testing.T) {
	svc := newTestAuthService()
	router := newFamilyRouter(svc)

	roleTokens := map[auth.Role]string{
		auth.RoleCustomer:   issueTestToken(t, svc, "cust-1", auth.RoleCustomer, "city-1"),
		auth.RoleRestaurant: issueTestToken(t, svc, "rest-1", auth.RoleRestaurant, "city-1"),
		auth.RoleRider:      issueTestToken(t, svc, "rider-1", auth.RoleRider, "city-1"),
		auth.RoleAdmin:      issueTestToken(t, svc, auth.AdminSubjectID, auth.RoleAdmin, ""),
	}

	for _, f := range testRouteFamilies() {
		for _, denied := range f.denied {
			t.Run(f.name+"/"+string(denied), func(t *testing.T) {
				rec := httptest.NewRecorder()
				req := httptest.NewRequest(http.MethodGet, f.path, nil)
				req.Header.Set("Authorization", "Bearer "+roleTokens[denied])
				router.ServeHTTP(rec, req)

				requireErrorEnvelope(t, rec, http.StatusForbidden, CodeForbidden)
			})
		}
	}
}

func TestRoleRoutes_CorrectRoleReachesHandlerForEveryFamily(t *testing.T) {
	svc := newTestAuthService()
	router := newFamilyRouter(svc)

	type actor struct {
		role  auth.Role
		id    string
		city  string
		token string
	}
	actors := map[auth.Role]actor{
		auth.RoleCustomer:   {role: auth.RoleCustomer, id: "cust-1", city: "city-1", token: issueTestToken(t, svc, "cust-1", auth.RoleCustomer, "city-1")},
		auth.RoleRestaurant: {role: auth.RoleRestaurant, id: "rest-1", city: "city-1", token: issueTestToken(t, svc, "rest-1", auth.RoleRestaurant, "city-1")},
		auth.RoleRider:      {role: auth.RoleRider, id: "rider-1", city: "city-1", token: issueTestToken(t, svc, "rider-1", auth.RoleRider, "city-1")},
		auth.RoleAdmin:      {role: auth.RoleAdmin, id: auth.AdminSubjectID, city: "", token: issueTestToken(t, svc, auth.AdminSubjectID, auth.RoleAdmin, "")},
	}

	for _, f := range testRouteFamilies() {
		for _, allowed := range f.allowed {
			t.Run(f.name+"/"+string(allowed), func(t *testing.T) {
				a := actors[allowed]
				rec := httptest.NewRecorder()
				req := httptest.NewRequest(http.MethodGet, f.path, nil)
				req.Header.Set("Authorization", "Bearer "+a.token)
				router.ServeHTTP(rec, req)

				if rec.Code != http.StatusOK {
					t.Fatalf("status = %d, want 200; body=%q", rec.Code, rec.Body.String())
				}
				want := a.id + "|" + string(a.role) + "|" + a.city
				if got := rec.Body.String(); got != want {
					t.Fatalf("handler principal = %q, want %q", got, want)
				}
			})
		}
	}
}
