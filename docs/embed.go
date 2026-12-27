// Package docs embeds the hand-written OpenAPI specification served at /docs.
package docs

import _ "embed"

// OpenAPISpec holds the raw docs/openapi.json document (PLAN §7 #11, T23).
//
//go:embed openapi.json
var OpenAPISpec []byte
