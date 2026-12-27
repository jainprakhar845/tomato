package httpapi

import (
	"encoding/json"
	"net/http"
)

// Error codes from docs/PLAN.md §7. Later tasks add conflict subcodes and any
// additional codes through the same helper.
const (
	CodeValidationError      = "VALIDATION_ERROR"
	CodeUnauthorized         = "UNAUTHORIZED"
	CodeForbidden            = "FORBIDDEN"
	CodeNotFound             = "NOT_FOUND"
	CodeConflict             = "CONFLICT"
	CodeIllegalTransition    = "ILLEGAL_TRANSITION"
	CodeOfferExpired         = "OFFER_EXPIRED"
	CodeOfferRevoked         = "OFFER_REVOKED"
	CodeCapacityExceeded     = "CAPACITY_EXCEEDED"
	CodeIdempotencyKeyReused = "IDEMPOTENCY_KEY_REUSED"
)

// errorBody is the inner object of the API error envelope.
type errorBody struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// errorEnvelope is the one error format used by every route:
// {"error":{"code":"...","message":"..."}}.
type errorEnvelope struct {
	Error errorBody `json:"error"`
}

// writeError renders err in the standard error envelope with the given HTTP
// status. It is the only place that writes an error response.
func writeError(w http.ResponseWriter, status int, code, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(errorEnvelope{
		Error: errorBody{Code: code, Message: message},
	}); err != nil {
		// The status line and headers are already committed. An encoding
		// failure here can only mean the client connection is gone.
		return
	}
}
