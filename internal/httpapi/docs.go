package httpapi

import (
	"net/http"

	"github.com/jainprakhar845/tomato/docs"
)

const docsHTML = `<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>Tomato API Docs</title>
  <style>
    :root { color-scheme: light dark; font-family: system-ui, -apple-system, Segoe UI, Roboto, sans-serif; }
    body { max-width: 960px; margin: 2rem auto; padding: 0 1rem; line-height: 1.5; }
    header { display: flex; justify-content: space-between; align-items: baseline; border-bottom: 1px solid #8884; padding-bottom: 0.75rem; margin-bottom: 1.5rem; }
    .badge { display: inline-block; font-size: 0.75rem; font-weight: 700; padding: 0.15rem 0.5rem; border-radius: 4px; background: #2563eb; color: #fff; margin-right: 0.5rem; text-transform: uppercase; }
    .endpoint { border: 1px solid #8884; border-radius: 8px; padding: 0.9rem 1rem; margin-bottom: 0.85rem; }
    .endpoint-head { display: flex; align-items: center; flex-wrap: wrap; gap: 0.5rem; }
    .path { font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace; font-weight: 600; }
    .summary { opacity: 0.85; }
    .desc { margin: 0.5rem 0 0; font-size: 0.92rem; opacity: 0.9; }
    pre { background: #8881; padding: 0.75rem; border-radius: 6px; overflow-x: auto; font-size: 0.85rem; }
  </style>
</head>
<body>
  <header>
    <div>
      <h1 id="api-title">Tomato API Documentation</h1>
      <p id="api-desc">Loading OpenAPI specification...</p>
    </div>
    <a href="/docs/openapi.json">openapi.json</a>
  </header>
  <main id="routes"></main>
  <script>
    fetch('/docs/openapi.json')
      .then(function (r) { return r.json(); })
      .then(function (spec) {
        if (spec.info) {
          document.getElementById('api-title').textContent = spec.info.title + ' (' + spec.info.version + ')';
          document.getElementById('api-desc').textContent = spec.info.description || '';
        }
        var container = document.getElementById('routes');
        var paths = spec.paths || {};
        Object.keys(paths).forEach(function (path) {
          var methods = paths[path];
          Object.keys(methods).forEach(function (method) {
            var op = methods[method];
            var card = document.createElement('section');
            card.className = 'endpoint';
            var head = document.createElement('div');
            head.className = 'endpoint-head';
            var badge = document.createElement('span');
            badge.className = 'badge';
            badge.textContent = method;
            var pathEl = document.createElement('span');
            pathEl.className = 'path';
            pathEl.textContent = path;
            var sum = document.createElement('span');
            sum.className = 'summary';
            sum.textContent = op.summary || '';
            head.appendChild(badge);
            head.appendChild(pathEl);
            head.appendChild(sum);
            card.appendChild(head);
            if (op.description) {
              var desc = document.createElement('p');
              desc.className = 'desc';
              desc.textContent = op.description;
              card.appendChild(desc);
            }
            container.appendChild(card);
          });
        });
      })
      .catch(function (err) {
        document.getElementById('api-desc').textContent = 'Failed to load /docs/openapi.json: ' + err;
      });
  </script>
</body>
</html>
`

func serveDocsHTML(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(docsHTML))
}

func serveOpenAPISpec(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(docs.OpenAPISpec)
}
