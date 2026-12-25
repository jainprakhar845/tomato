// Package httpapi contains the HTTP handlers, routing, request validation and
// error mapping for the Tomato API. It never contains SQL or domain logic.
package httpapi

import (
	"net/http"

	"github.com/jainprakhar845/tomato/internal/auth"
	"github.com/jainprakhar845/tomato/internal/orders"
)

// Router dispatches requests by path and method. It is built on net/http's
// ServeMux for path matching (including wildcards such as {id}) and keeps its
// own method table so that an unsupported method gets the same JSON error
// envelope as an unknown path instead of net/http's plain-text 405.
//
// Routes are registered once during startup, before the router is served.
type Router struct {
	mux   *http.ServeMux
	paths map[string]map[string]http.Handler
	authn *auth.Service
}

// NewRouter builds the API router and registers the public routes that need no
// authentication. Protected routes are added by later tasks with
// HandleProtected or HandleRole. authn must be non-nil.
func NewRouter(authn *auth.Service) *Router {
	r := &Router{
		mux:   http.NewServeMux(),
		paths: make(map[string]map[string]http.Handler),
		authn: authn,
	}

	// Unmatched paths also use the standard error envelope.
	r.mux.HandleFunc("/", func(w http.ResponseWriter, _ *http.Request) {
		writeError(w, http.StatusNotFound, CodeNotFound, "route not found")
	})

	r.Handle(http.MethodGet, "/healthz", http.HandlerFunc(healthz))
	return r
}

// Handle registers a public handler for method and path.
func (r *Router) Handle(method, path string, h http.Handler) {
	r.register(method, path, h)
}

// HandleProtected registers a handler that requires a valid bearer token of
// any role.
func (r *Router) HandleProtected(method, path string, h http.Handler) {
	r.register(method, path, requireRoles(r.authn, h))
}

// HandleRole registers a handler that requires a valid bearer token whose
// principal has one of roles. With no roles it behaves like HandleProtected.
func (r *Router) HandleRole(method, path string, h http.Handler, roles ...auth.Role) {
	r.register(method, path, requireRoles(r.authn, h, roles...))
}

// RegisterOrders mounts the order routes handled by svc.
func (r *Router) RegisterOrders(svc *orders.Service) {
	h := &ordersHandler{svc: svc}
	r.HandleRole(http.MethodPost, "/api/orders", http.HandlerFunc(h.create), auth.RoleCustomer)
}

func (r *Router) register(method, path string, h http.Handler) {
	methods, ok := r.paths[path]
	if !ok {
		methods = make(map[string]http.Handler)
		r.paths[path] = methods
		r.mux.HandleFunc(path, r.dispatch(path))
	}
	methods[method] = h
}

// dispatch selects the handler registered for the request method on path.
// An unregistered method is treated as an unknown route and gets the standard
// JSON 404 envelope.
func (r *Router) dispatch(path string) http.HandlerFunc {
	return func(w http.ResponseWriter, req *http.Request) {
		h, ok := r.paths[path][req.Method]
		if !ok {
			writeError(w, http.StatusNotFound, CodeNotFound, "route not found")
			return
		}
		h.ServeHTTP(w, req)
	}
}

// ServeHTTP implements http.Handler.
func (r *Router) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	r.mux.ServeHTTP(w, req)
}

// healthz reports that the process is up. It is not part of the brief.
//
// OUT-OF-BRIEF: A14 (/healthz is a liveness route; see docs/ambiguous-not-focused.md).
func healthz(w http.ResponseWriter, _ *http.Request) {
	w.WriteHeader(http.StatusOK)
}
