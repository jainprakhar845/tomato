# Tomato Delivery Backend

Single-deployable Go backend for order management, asynchronous rider dispatch, live SSE order tracking, signed payment webhooks, and deterministic tool-grounded support Q&A.

- **Postgres** is the source of truth (row locks, partial unique indexes, conditional updates).
- **Redis** is used on the hot path only (rider GEO positions, presence TTLs, `dispatch:ready` stream, tracking pub/sub).
- **Architecture:** `handler -> service -> store` using `net/http`, `pgx`, `go-redis`, and SQL migrations.

---

## Documentation

- [ARCHITECTURE.md](./ARCHITECTURE.md) — as-built architecture, Mermaid diagrams, Postgres/Redis data model, state machines, concurrency locks, and worker loops.
- [TRADE_OFFS.md](./TRADE_OFFS.md) — design trade-offs, accepted limits/risks, and when to revisit/scaling path.
- [docs/BRIEF.md](./docs/BRIEF.md) — original requirements.
- [docs/PLAN.md](./docs/PLAN.md) — design and task plan.
- [docs/design-change.md](./docs/design-change.md) — post-implementation defect fixes.
- [docs/ambiguous-not-focused.md](./docs/ambiguous-not-focused.md) — out-of-brief and deprioritized decisions (`A1`–`A15`).
- [docs/openapi.json](./docs/openapi.json) — OpenAPI 3.0.3 schema (also served live at `GET /docs`).

---

## How to Run

### 1. Prerequisites

- Go 1.27.4 or a compatible toolchain (see `go.mod`)
- Docker and Docker Compose (for local Postgres 16 and Redis 7)

### 2. Start Postgres & Redis and apply migrations

```bash
make up
make migrate
```

(Or directly without `make`: `docker compose up -d --wait`, then `DATABASE_URL=postgres://tomato:tomato@localhost:5432/tomato?sslmode=disable go run ./cmd/tomato --migrate`. Normal server startup also checks Postgres/Redis connectivity and applies pending migrations automatically.)

Stop the local dependencies later with:

```bash
make down
```

### 3. Start the server

```bash
DATABASE_URL=postgres://tomato:tomato@localhost:5432/tomato?sslmode=disable REDIS_ADDR=localhost:6379 JWT_SECRET=dev-secret EVAL_ENABLED=true go run ./cmd/tomato --role=all --workers=4
```

Once started, verify the server is up:
- Health check: `http://localhost:8080/healthz` (`200 OK`)
- API docs: `http://localhost:8080/docs`
- OpenAPI JSON: `http://localhost:8080/docs/openapi.json`

### 4. Build & deploy as a single binary

```bash
go build -o tomato ./cmd/tomato
```

Run in one process (`--role=all`) or scale API and worker processes independently:

| Flag                   | Behavior                                                                                     |
| ---------------------- | -------------------------------------------------------------------------------------------- |
| `--role=all` (default) | Runs both the HTTP API server and the dispatch worker/sweeps in one process.                 |
| `--role=api`           | Stateless HTTP API + SSE tracking hub only (horizontally scalable).                          |
| `--role=worker`        | Redis stream consumer (`dispatch:ready`) and background sweeps only.                         |
| `--workers=N`          | Overrides `WORKER_COUNT` for dispatch stream consumer concurrency (`0` uses `WORKER_COUNT`). |
| `--migrate`            | Applies pending SQL migrations to `DATABASE_URL` and exits.                                  |

---

## API Documentation (`/docs`)

- `GET /docs` — Interactive OpenAPI documentation page (`200 text/html`).
- `GET /docs/openapi.json` — Hand-written OpenAPI 3.0.3 specification (`200 application/json`).
- `GET /healthz` — Liveness probe (`200` empty body).

---

## Key Contract Details

### Authentication and errors

Protected routes require `Authorization: Bearer <JWT>`. Tokens carry `sub`, `role`, `city`, and `exp`; actor tokens are valid for 24 hours and admin tokens for 48 hours. There is no login or refresh-token route. Obtain test tokens from `POST /api/eval/actors` or `POST /api/eval/admin`.

API errors use one JSON envelope:

```json
{"error":{"code":"VALIDATION_ERROR","message":"human-readable details"}}
```

Common codes include `UNAUTHORIZED`, `FORBIDDEN`, `NOT_FOUND`, `CONFLICT`, `ILLEGAL_TRANSITION`, `OFFER_EXPIRED`, `OFFER_REVOKED`, `CAPACITY_EXCEEDED`, `IDEMPOTENCY_KEY_REUSED`, and `INTERNAL_ERROR`.

### Required `Idempotency-Key` on `POST /api/orders`

Every `POST /api/orders` request **must** include an `Idempotency-Key` header (missing header returns `400 VALIDATION_ERROR`).

- Same key + same request body → returns `200 OK` with the original order.
- Same key + different request body → returns `409 IDEMPOTENCY_KEY_REUSED`.
- The key is stored on the order and can also be used to query `POST /api/support/ask` (scoped to the caller).

Example:

```bash
curl -X POST http://localhost:8080/api/orders \
  -H "Authorization: Bearer <customer-token>" \
  -H "Idempotency-Key: order-001" \
  -H "Content-Type: application/json" \
  -d '{
    "restaurant_id":"<restaurant-id>",
    "delivery":{"lat":12.9716,"lng":77.5946},
    "items":[{"name":"Tomato pizza","qty":1,"price":399}],
    "total":399
  }'
```

### Live Tracking SSE Channel (`GET /api/orders/:id/track`)

Authorized for the owning customer, the order's restaurant, the actively assigned rider, and `admin` (others receive `403 FORBIDDEN`).

- Response headers: `Content-Type: text/event-stream`, `Cache-Control: no-cache`, `Connection: keep-alive`.
- Connection registration happens **before** reading the initial snapshot so events published concurrently are never missed.
- **Events emitted:**
  - `event: status` — order state changes (`PLACED`, `ACCEPTED`, `READY`, `PICKED_UP`, `DELIVERED`, `CANCELLED`).
  - `event: assignment` — rider offer acceptance / revocation updates.
  - `event: location` — real rider coordinates (`lat`, `lng`, `ts` in server-received Unix milliseconds); never fabricated when no ping exists.
  - `event: eta` — remaining `eta_seconds` and `distance_km` computed at `ETA_SPEED_KMPH` (before pickup: rider → restaurant + 120s pickup buffer + restaurant → customer; after pickup: rider → customer).
- **Keep-alive:** `: keepalive\n\n` SSE comment sent every `SSE_KEEPALIVE_SECONDS` (default `15`).

### Payment Webhook (`POST /api/payments/webhook`)

Authenticated via `X-Signature: t=<unix_seconds>,v1=<hex_hmac_sha256>` computed over `"<t>.<raw_body>"` using `WEBHOOK_SECRET`:

- Default `WEBHOOK_SECRET`: `whsec_aiopen_r2_test`
- Maximum timestamp skew: `WEBHOOK_TOLERANCE_SECONDS` (default `300` seconds)
- Orders transition `PLACED -> ACCEPTED` **only** upon a verified `payment.succeeded` event. Events are deduplicated idempotently by `id`.

### Evaluation Hooks & Admin Onboarding (`EVAL_ENABLED`)

When `EVAL_ENABLED=true`, two test hooks are mounted (when `false`, both return `404`):

- `POST /api/eval/actors` — Seeds riders (online within 500 m of `near`), restaurants, and customers in a shared eval city with 24 h JWTs. Exact request and response shapes:

```json
// Request
{"riders":3,"restaurants":1,"customers":2,"near":{"lat":12.9716,"lng":77.5946},"rider_capacity":2}

// Response
{
  "riders":[{"id":"<uuid>","token":"<jwt>","capacity":2}],
  "restaurants":[{"id":"<uuid>","token":"<jwt>"}],
  "customers":[{"id":"<uuid>","token":"<jwt>"}]
}
```

- `POST /api/eval/admin` — **The only admin onboarding path** (there is no login route). Returns the fixed admin ID (`a0000000-0000-4000-8000-000000000001`) and a 48 h admin JWT (`{"id","token"}`). There is no refresh-token mechanism; call this endpoint again for a fresh admin JWT.

Never enable `EVAL_ENABLED=true` in a production deployment.

### Support

`POST /api/support/ask` accepts `{"order_id":"<order-id-or-idempotency-key>","question":"where is my order?"}` for a customer or admin. It uses persisted order, assignment, rider position, and status data and returns `{"answer":"...","delay_reason":"..."}`. Customer access is scoped to their own order or idempotency key.

---

## Environment Variables

| Variable                               | Default                | Description                                                                     |
| -------------------------------------- | ---------------------- | ------------------------------------------------------------------------------- |
| `DATABASE_URL`                         | _(required)_           | Postgres connection DSN                                                         |
| `JWT_SECRET`                           | _(required)_           | HS256 JWT signing secret                                                        |
| `TOMATO_TEST_DATABASE_URL`             | _(required for tests)_ | Postgres DSN for integration tests                                              |
| `TOMATO_TEST_REDIS_ADDR`               | _(required for tests)_ | Redis address for integration tests                                             |
| `REDIS_ADDR`                           | `localhost:6379`       | Redis server address (7.0+)                                                     |
| `HTTP_ADDR`                            | `:8080`                | HTTP listen address                                                             |
| `WEBHOOK_SECRET`                       | `whsec_aiopen_r2_test` | HMAC-SHA256 secret for `POST /api/payments/webhook`                             |
| `EVAL_ENABLED`                         | `false`                | Mounts `/api/eval/actors` and `/api/eval/admin` when `true`                     |
| `WORKER_COUNT`                         | `4`                    | Concurrent `dispatch:ready` stream consumers                                    |
| `OFFER_TTL_SECONDS`                    | `30`                   | Dispatch offer expiration window                                                |
| `OFFER_RETRY_COOLDOWN_SECONDS`         | `90`                   | Cooldown before re-offering the same order to a rider after expiry/lease-revoke |
| `DISPATCH_RADIUS_KM`                   | `5`                    | Initial nearest-rider search radius                                             |
| `DISPATCH_RADIUS_MAX_KM`               | `10`                   | Fallback maximum search radius                                                  |
| `RIDER_OFFLINE_SECONDS`                | `60`                   | Silence duration after which a rider is marked offline                          |
| `ASSIGNMENT_LEASE_SECONDS`             | `240`                  | Ping silence threshold before revoking an active `READY` assignment             |
| `ASSIGNMENT_DB_LEASE_FALLBACK_SECONDS` | `900`                  | Fallback DB lease threshold used only when Redis `pos:` is missing              |
| `PAYMENT_TIMEOUT_MINUTES`              | `15`                   | Duration before an unpaid `PLACED` order expires                                |
| `ETA_SPEED_KMPH`                       | `20`                   | Assumed rider speed used for ETA calculation                                    |
| `WEBHOOK_TOLERANCE_SECONDS`            | `300`                  | Allowed signature timestamp skew for payment webhooks                           |
| `SWEEP_INTERVAL_MS`                    | `1000`                 | Base interval for worker background sweeps                                      |
| `XAUTOCLAIM_MIN_IDLE_MS`               | `60000`                | Idle time before pending stream messages are reclaimed                          |
| `SSE_KEEPALIVE_SECONDS`                | `15`                   | Interval between SSE keep-alive comments                                        |

---

## Verification

Start the local dependencies before running integration tests:

```bash
make up
make fmt
make vet
make test
```

`make test` uses `TOMATO_TEST_DATABASE_URL` and `TOMATO_TEST_REDIS_ADDR`, both of which default to the Compose Postgres/Redis stack in this Makefile.
