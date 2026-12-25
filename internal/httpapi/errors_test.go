package httpapi

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

type decodedError struct {
	Code    string
	Message string
}

// requireErrorEnvelope asserts that rec holds exactly the standard error
// envelope with the given status and code, and returns the decoded code and
// message.
func requireErrorEnvelope(t *testing.T, rec *httptest.ResponseRecorder, wantStatus int, wantCode string) decodedError {
	t.Helper()

	res := rec.Result()
	defer res.Body.Close()

	if res.StatusCode != wantStatus {
		t.Fatalf("status = %d, want %d; body=%s", res.StatusCode, wantStatus, rec.Body.String())
	}
	if ct := res.Header.Get("Content-Type"); ct != "application/json" {
		t.Fatalf("Content-Type = %q, want application/json", ct)
	}

	var raw map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &raw); err != nil {
		t.Fatalf("body is not valid JSON: %v; body=%q", err, rec.Body.String())
	}
	if len(raw) != 1 {
		t.Fatalf("top-level keys = %v, want only error", raw)
	}
	inner, ok := raw["error"].(map[string]any)
	if !ok {
		t.Fatalf("error = %#v, want an object", raw["error"])
	}
	if len(inner) != 2 {
		t.Fatalf("error keys = %v, want only code and message", inner)
	}
	code, ok := inner["code"].(string)
	if !ok || code != wantCode {
		t.Fatalf("error.code = %#v, want %q", inner["code"], wantCode)
	}
	message, ok := inner["message"].(string)
	if !ok || message == "" {
		t.Fatalf("error.message = %#v, want a non-empty string", inner["message"])
	}
	return decodedError{Code: code, Message: message}
}

func TestWriteError_UsesStandardEnvelope(t *testing.T) {
	tests := []struct {
		name   string
		status int
		code   string
		msg    string
	}{
		{name: "validation", status: http.StatusBadRequest, code: CodeValidationError, msg: "invalid request body"},
		{name: "unauthorized", status: http.StatusUnauthorized, code: CodeUnauthorized, msg: "bearer token required"},
		{name: "forbidden", status: http.StatusForbidden, code: CodeForbidden, msg: `not allowed to read "order"`},
		{name: "not found", status: http.StatusNotFound, code: CodeNotFound, msg: "order not found\nwith newline"},
		{name: "conflict", status: http.StatusConflict, code: CodeConflict, msg: "illegal transition"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			writeError(rec, tt.status, tt.code, tt.msg)

			got := requireErrorEnvelope(t, rec, tt.status, tt.code)
			if got.Message != tt.msg {
				t.Fatalf("error.message = %q, want %q", got.Message, tt.msg)
			}
		})
	}
}
