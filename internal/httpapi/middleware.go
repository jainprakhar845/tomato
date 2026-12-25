package httpapi

import (
	"net/http"
	"strings"

	"github.com/jainprakhar845/tomato/internal/auth"
)

// requireRoles authenticates the bearer token and, when roles is non-empty,
// requires the principal to have one of them. It stores the principal in the
// request context for the handler.
func requireRoles(authn *auth.Service, next http.Handler, roles ...auth.Role) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		token, ok := bearerToken(r.Header.Get("Authorization"))
		if !ok {
			writeError(w, http.StatusUnauthorized, CodeUnauthorized, "bearer token required")
			return
		}
		principal, err := authn.Authenticate(token)
		if err != nil {
			writeError(w, http.StatusUnauthorized, CodeUnauthorized, "invalid bearer token")
			return
		}
		if len(roles) > 0 && !principal.HasRole(roles...) {
			writeError(w, http.StatusForbidden, CodeForbidden, "role not allowed")
			return
		}
		ctx := auth.WithPrincipal(r.Context(), principal)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

// bearerToken extracts a single bearer token from an Authorization header
// value. The scheme is case-insensitive per RFC 7235; the token must be a
// non-empty value without whitespace.
func bearerToken(header string) (string, bool) {
	scheme, token, found := strings.Cut(header, " ")
	if !found || !strings.EqualFold(scheme, "Bearer") {
		return "", false
	}
	token = strings.TrimSpace(token)
	if token == "" || strings.ContainsAny(token, " \t") {
		return "", false
	}
	return token, true
}
