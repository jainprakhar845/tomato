package httpapi

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestHealthz_Returns200WithEmptyBodyAndNoToken(t *testing.T) {
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/healthz", nil)

	NewRouter(newTestAuthService()).ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body=%q", rec.Code, rec.Body.String())
	}
	if rec.Body.Len() != 0 {
		t.Fatalf("body = %q, want empty", rec.Body.String())
	}
}

func TestRouter_UnknownPathAndWrongMethodUseErrorEnvelope(t *testing.T) {
	tests := []struct {
		name   string
		method string
		path   string
	}{
		{name: "unknown path", method: http.MethodGet, path: "/no-such-route"},
		{name: "unknown api path", method: http.MethodGet, path: "/api/no-such-route"},
		{name: "wrong method on healthz", method: http.MethodPost, path: "/healthz"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			req := httptest.NewRequest(tt.method, tt.path, nil)

			NewRouter(newTestAuthService()).ServeHTTP(rec, req)

			requireErrorEnvelope(t, rec, http.StatusNotFound, CodeNotFound)
		})
	}
}
