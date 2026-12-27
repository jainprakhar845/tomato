package httpapi

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestDocs_Returns200HTMLAndLinksSpec(t *testing.T) {
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/docs", nil)

	NewRouter(newTestAuthService()).ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body=%q", rec.Code, rec.Body.String())
	}
	ct := rec.Header().Get("Content-Type")
	if !strings.HasPrefix(ct, "text/html") {
		t.Fatalf("Content-Type = %q, want text/html", ct)
	}
	if !strings.Contains(rec.Body.String(), "/docs/openapi.json") {
		t.Fatalf("docs HTML missing /docs/openapi.json reference")
	}
}

func TestDocsOpenAPI_ServesValidSpecCoveringAllPlanRoutes(t *testing.T) {
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/docs/openapi.json", nil)

	NewRouter(newTestAuthService()).ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body=%q", rec.Code, rec.Body.String())
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Fatalf("Content-Type = %q, want application/json", ct)
	}

	var spec struct {
		OpenAPI    string `json:"openapi"`
		Components struct {
			Responses map[string]any `json:"responses"`
		} `json:"components"`
		Paths map[string]map[string]any `json:"paths"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &spec); err != nil {
		t.Fatalf("invalid JSON in /docs/openapi.json: %v", err)
	}
	if !strings.HasPrefix(spec.OpenAPI, "3.") {
		t.Fatalf("openapi = %q, want 3.x", spec.OpenAPI)
	}
	if _, ok := spec.Components.Responses["InternalServerError"]; !ok {
		t.Fatalf("missing components.responses.InternalServerError in openapi.json")
	}

	requiredRoutes := []struct {
		path   string
		method string
	}{
		{"/api/orders", "post"},
		{"/api/orders/{id}", "get"},
		{"/api/orders/{id}/status", "post"},
		{"/api/orders/{id}/track", "get"},
		{"/api/riders/{id}/location", "post"},
		{"/api/riders/{id}/offers", "get"},
		{"/api/riders/{id}/offers/{offerId}/accept", "post"},
		{"/api/payments/webhook", "post"},
		{"/api/support/ask", "post"},
		{"/api/eval/actors", "post"},
		{"/api/eval/admin", "post"},
		{"/docs", "get"},
		{"/docs/openapi.json", "get"},
		{"/healthz", "get"},
	}
	for _, rt := range requiredRoutes {
		methods, ok := spec.Paths[rt.path]
		if !ok {
			t.Fatalf("missing path %q in openapi.json", rt.path)
		}
		opRaw, ok := methods[rt.method]
		if !ok {
			t.Fatalf("missing method %s on path %q in openapi.json", rt.method, rt.path)
		}
		if strings.HasPrefix(rt.path, "/api/") {
			op, _ := opRaw.(map[string]any)
			responses, _ := op["responses"].(map[string]any)
			if _, ok := responses["500"]; !ok {
				t.Fatalf("route %s %s missing 500 error response", strings.ToUpper(rt.method), rt.path)
			}
		}
	}

	// Verify POST /api/eval/admin explicitly documents purpose and EVAL_ENABLED gating (PLAN §13 T23).
	adminOp, ok := spec.Paths["/api/eval/admin"]["post"].(map[string]any)
	if !ok {
		t.Fatalf("/api/eval/admin post operation is not an object")
	}
	desc, _ := adminOp["description"].(string)
	for _, want := range []string{"EVAL_ENABLED", "404", "48h", "refresh", "production"} {
		if !strings.Contains(desc, want) {
			t.Fatalf("/api/eval/admin description %q missing %q", desc, want)
		}
	}
}
