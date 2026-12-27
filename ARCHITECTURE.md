# Tomato — Architecture & Data Model

This document describes the **as-built** architecture, Mermaid diagrams, and Postgres/Redis data model of the Tomato delivery backend.
For design trade-offs, accepted limits, and future scaling steps, see [TRADE_OFFS.md](./TRADE_OFFS.md).

Related references: [docs/BRIEF.md](./docs/BRIEF.md) (requirements), [docs/PLAN.md](./docs/PLAN.md) (design & task plan), [docs/design-change.md](./docs/design-change.md) (post-implementation fixes), [docs/ambiguous-not-focused.md](./docs/ambiguous-not-focused.md) (out-of-brief & deprioritized decisions `A1`–`A15`), [docs/openapi.json](./docs/openapi.json) (API schema).

---

## 1. System Overview & Core Principles

Tomato is a single-deployable Go (`1.27.4`) backend built for **50,000+ orders/day per city** across multiple cities in a single country, with minimal dependencies (`net/http`, `pgx/v5`, `go-redis/v9`, standard-library HS256 JWT; no ORM, no web framework).

**Guiding principles**
- **Postgres 16 is the source of truth.** Every business invariant (idempotency, state transitions, single-rider assignment, capacity bounds, online-epoch CAS, durable dispatch state, compensation outbox) is enforced in Postgres with constraints, partial unique indexes, conditional updates, and row locks — never with in-memory mutexes or Redis locks.
- **Redis 7 is hot-path only.** Positions (`geo:`, `pos:`), presence TTLs (`ping:`), dispatch wake-ups (`dispatch:ready`), tracking fan-out (`events:order:*`), and tracking lookup caches (`orders_of:`, `ordergeo:`) live in Redis. Losing Redis degrades latency or freshness, never correctness.
- **Strict layering:** `handler (internal/httpapi) -> service -> store (pgx SQL / go-redis)`. Handlers contain no SQL; services contain no HTTP types; `context.Context` is propagated everywhere.
- **Async dispatch only.** HTTP handlers never select a rider; `MarkReady` persists `dispatch_state` inside the `READY` transaction and performs a best-effort post-commit `XADD` wake-up. All rider selection happens in worker goroutines.
- **Multi-city isolation without sharding.** Every city, customer, restaurant, rider, and order carries `city_id`. One global `dispatch:ready` stream carries `{order_id, city_id}`; spatial keys (`geo:riders:{city_id}`) and SQL ownership checks strictly prevent cross-city orders or assignments.

**Binary roles & lifecycle** (`cmd/tomato/main.go`)

| Flag | Behavior |
|---|---|
| `--role=all` (default) | Runs both the HTTP API + SSE hub and the dispatch worker/sweeps in one process. |
| `--role=api` | Stateless HTTP API + shared Redis `PSUBSCRIBE` bridge + in-memory SSE hub only. |
| `--role=worker` | Redis `dispatch:ready` consumer group + 8 background worker loops only (no HTTP listener). |
| `--workers=N` | Overrides `WORKER_COUNT` (default `4`) for concurrent stream consumer goroutines. |
| `--migrate` | Acquires Postgres advisory lock `0x746f6d61746f4d47`, applies pending SQL migrations, and exits. |

On startup, `tomato` verifies both Postgres and Redis connectivity before applying embedded SQL migrations (`db/migrations/`). In `worker`/`all` roles, `EnsureGroup` runs synchronously before printing `tomato: ready`. In `api`/`all` roles, `tracking.Bridge` confirms its initial `PSUBSCRIBE events:order:*` before accepting HTTP traffic. On shutdown, `Bridge` and `Hub` close before `http.Server.Shutdown` (10s timeout) so open SSE connections drain immediately, and all worker loops exit before Postgres/Redis pools close.

---

## 2. High-Level System Architecture

```mermaid
flowchart LR
    subgraph Clients["External Clients"]
        Cust["Customer Client"]
        Rest["Restaurant Client"]
        Rider["Rider App (5s pings)"]
        PSP["Payment Provider (HMAC Webhook)"]
        Eval["Eval Harness (EVAL_ENABLED=true)"]
    end

    subgraph Tomato["cmd/tomato (single binary: --role=all|api|worker)"]
        subgraph API["API Role (stateless + SSE hub)"]
            Router["httpapi (net/http ServeMux, JWT, error envelope)"]
            OrdersSvc["orders (state machine, idempotency, cancel)"]
            RidersSvc["riders (pings, ETA publish, compensation)"]
            PaySvc["payments (raw-body HMAC, dedupe)"]
            SupSvc["support (deterministic 4-tool pipeline)"]
            EvalSvc["eval (actor & fixed-admin JWT minting)"]
            SSE["tracking.Hub + Bridge (single PSUBSCRIBE)"]
        end

        subgraph Worker["Worker Role (--workers=N)"]
            Consumers["Dispatch Consumers (XREADGROUP -> GEO -> Offer)"]
            Reconciler["Reconciler (3s, dispatch_state scan)"]
            Reclaimer["PEL Reclaimer (30s, XAUTOCLAIM)"]
            OfferExp["Offer Expiry Sweep (1s)"]
            LeaseSw["Lease Expiry Sweep (5s)"]
            OfflineSw["Offline Riders Sweep (5s)"]
            UnpaidSw["Unpaid Expiry Sweep (10s)"]
            OutboxSw["Outbox Delivery Sweep (5s, NoopSender)"]
            RebuildSw["Channel Rebuild Sweep (30s, scoped SCAN)"]
        end
    end

    subgraph PG["Postgres 16 (Source of Truth)"]
        CoreDB["cities, customers, restaurants, riders, rider_geo_cleanup"]
        OrderDB["orders, order_items, dispatch_state"]
        DispDB["offers, assignments"]
        PayDB["webhook_events, payments"]
        OutboxDB["notifications_outbox"]
    end

    subgraph Redis["Redis 7 (Hot Path Only)"]
        Stream["STREAM dispatch:ready (group: workers)"]
        Geo["GEO geo:riders:{city_id}"]
        Presence["STRING ping:{rider_id} (TTL 60s) + HASH pos:{rider_id}"]
        TrackKeys["SET orders_of:rider:{id} + HASH ordergeo:{id}"]
        PubSub["PUB/SUB events:order:{order_id}"]
    end

    Cust --> Router
    Rest --> Router
    Rider --> Router
    PSP --> Router
    Eval -.-> Router

    Router --> OrdersSvc
    Router --> RidersSvc
    Router --> PaySvc
    Router --> SupSvc
    Router --> EvalSvc
    Router --> SSE

    OrdersSvc --> OrderDB
    OrdersSvc -.->|"after READY commit: XADD"| Stream
    OrdersSvc -.->|"after commit: status/assignment"| PubSub
    OrdersSvc -.->|"PICKED_UP / terminal"| TrackKeys

    PaySvc --> PayDB
    PaySvc --> OrderDB
    PaySvc --> OutboxDB
    PaySvc -.->|"after commit: status"| PubSub

    RidersSvc -->|"TxPipelined: GEOADD + HSET pos + SET ping GET"| Geo
    RidersSvc -->|"TxPipelined: GEOADD + HSET pos + SET ping GET"| Presence
    RidersSvc -.->|"only if ping was missing: MarkOnline"| CoreDB
    RidersSvc -->|"steady-state read: orders_of + ordergeo"| TrackKeys
    RidersSvc -.->|"location + eta"| PubSub

    Router -->|"ListOffers / AcceptOffer"| DispDB
    SupSvc --> OrderDB
    SupSvc --> DispDB
    SupSvc --> Presence

    Stream --> Consumers
    Consumers --> OrderDB
    Consumers --> Geo
    Consumers --> Presence
    Consumers --> DispDB

    Reconciler --> OrderDB
    Reconciler --> Stream
    Reclaimer --> Stream
    OfferExp --> DispDB
    OfferExp --> OrderDB
    OfferExp -.-> Stream
    LeaseSw --> DispDB
    LeaseSw --> Presence
    LeaseSw --> OutboxDB
    LeaseSw -.-> Stream
    OfflineSw --> CoreDB
    OfflineSw --> Presence
    OfflineSw --> Geo
    UnpaidSw --> OrderDB
    UnpaidSw -.-> PubSub
    OutboxSw --> OutboxDB
    RebuildSw --> DispDB
    RebuildSw --> TrackKeys

    PubSub --> SSE
    SSE -.->|"initial / reconnect snapshot"| OrderDB
    SSE -.->|"initial / reconnect snapshot"| Presence
```

### Package layout

| Package | Responsibility |
|---|---|
| `cmd/tomato` | CLI flags (`--role`, `--workers`, `--migrate`), startup checks, dependency wiring, graceful shutdown |
| `db/migrations` | Embedded SQL migrations `0001`–`0005` (`embed.FS`) |
| `internal/config` | Env loading, defaults, and range validation |
| `internal/platform/postgres` | `pgxpool` setup, `RunInTx` (rollback on non-nil error), advisory-locked migration runner |
| `internal/platform/redis` | `go-redis` client, key builders, location store, dispatch queue/GEO search, tracking store |
| `internal/platform/clock` | Injectable clock interface (`System` in prod, fake clock in tests) |
| `internal/auth` | Hand-rolled HS256 JWT (`sub`, `role`, `city`, `exp`), role constants, fixed admin subject |
| `internal/httpapi` | `net/http` `ServeMux` router, custom method dispatch (JSON 404 envelope), auth middleware, handlers, SSE |
| `internal/orders` | Order creation (`Idempotency-Key` + canonical SHA-256), transition table, `MarkReady`, rider fence, cancellation |
| `internal/riders` | Ping ingestion, Redis-first write with compensation (`ClearPing`/`UndoPing`), `MarkOnline`, live location/ETA publish |
| `internal/dispatch` | `OfferService`/`OfferStore`, `Worker`, `Reconciler`, `OfferExpirySweeper`, `LeaseSweeper`, `OfflineSweeper`, `UnpaidExpirySweeper`, `ChannelRebuildSweeper`, `OutboxSweeper` |
| `internal/payments` | Constant-time raw-body HMAC verification, timestamp skew check, deduped webhook processing |
| `internal/tracking` | Shared `PSUBSCRIBE` bridge (`ChannelWithSubscriptions`), non-blocking `Hub`, Haversine ETA calculator, event types |
| `internal/support` | Deterministic query normalizer and 4-tool pipeline (`get_order`, `get_assignment`, `get_rider_position`, `get_delay_cause`) |
| `internal/eval` | `EVAL_ENABLED`-gated actor seeding and fixed-admin JWT issuance |
| `internal/types` | Shared domain structs and status/reason enums (no HTTP imports) |

---

## 3. Core Flows

### 3.1 Async Dispatch & Offer Acceptance

`MarkReady` commits the status transition and `dispatch_state` row together before issuing a best-effort `XADD`. Workers validate UUID syntax, load an unlocked order snapshot, search `geo:riders:{city_id}` within `5 km` (then `10 km`, skipping already-tried riders), filter out riders in cooldown (2 queries per job) and riders lacking a fresh `ping:` key (1 `MGET`), and run one small transaction per candidate.

```mermaid
sequenceDiagram
    participant Rest as Restaurant
    participant API as httpapi / orders
    participant PG as Postgres (Read Committed)
    participant Redis as Redis (stream / GEO / ping / tracking)
    participant W as Dispatch Worker
    participant Rider as Rider

    Rest->>API: POST /api/orders/:id/status (READY)
    API->>PG: tx: lock order -> ACCEPTED->READY + upsert dispatch_state
    PG-->>API: commit
    API-->>Redis: post-commit XADD dispatch:ready {order_id, city_id}
    API-->>Rest: 200 Order (READY)

    W->>Redis: XREADGROUP dispatch:ready (group: workers)
    W->>PG: unlocked LoadDispatchSnapshot (city, status, rest lat/lng, active offer/assign)
    alt invalid UUID / missing / city mismatch / not READY / already offered or assigned
        W->>Redis: XACK
    else eligible READY order
        W->>Redis: GEOSEARCH geo:riders:{city_id} 5km ASC (unbounded)
        W->>PG: LoadCooldownRiders (2 queries: offers + assignments, 90s)
        W->>Redis: MGET ping:{rider_id}... (preserve nearest-first order)
        loop each candidate (5km, then fall through to 10km skipping tried)
            W->>PG: tx: lock order -> check READY -> lock rider -> (ACTIVE+OFFERED < cap) -> INSERT offer + reset attempt=0
        end
        alt offer created or job-stop error
            W->>Redis: XACK
        else no available candidate within 10km
            W->>PG: DeferOrder (upsert dispatch_state backoff 5s..30s)
            W->>Redis: XACK
        end
    end

    Rider->>API: POST /api/riders/:id/offers/:offerId/accept
    API->>PG: tx: verify rider in city -> unlocked lookup order_id
    API->>PG: lock order -> lock offer -> check ownership/status/expiry
    alt OFFERED and expires_at <= now()
        API->>PG: UPDATE offers SET EXPIRED, ended_at=now() -> COMMIT (callback returns nil)
        API-->>Redis: best-effort XADD dispatch:ready (if READY & unassigned)
        API-->>Rider: 409 OFFER_EXPIRED
    else valid OFFERED and order READY
        API->>PG: lock rider -> count ACTIVE assignments
        alt ACTIVE >= capacity
            API->>PG: UPDATE offers SET REVOKED(CAPACITY) -> COMMIT (callback returns nil)
            API-->>Redis: best-effort XADD dispatch:ready
            API-->>Rider: 409 CAPACITY_EXCEEDED
        else ACTIVE < capacity
            API->>PG: INSERT assignment (ACTIVE, token+1, fallback lease 900s)
            API->>PG: UPDATE offer ACCEPTED + UPDATE order active_assignment_id, token+1
            PG-->>API: commit
            API-->>Redis: post-commit SADD orders_of + HSET ordergeo (TTL 7200s) + PUBLISH assignment
            API-->>Rider: 200 {offer_id, order_id, status: ACCEPTED}
        end
    end
```

### 3.2 Rider Location Ping & Offline Sweep Race Protection

Steady-state pings execute **zero Postgres writes**. Postgres is updated only when `SET ping:{rider_id} 1 EX 60 GET` returns `nil`. `online_epoch` acts as a compare-and-set guard so a racing ping prevents the offline sweep from marking the rider offline, and `rider_geo_cleanup` ensures GEO removal finishes even across Redis failures or crashes.

```mermaid
sequenceDiagram
    participant Rider as Rider (every ~5s)
    participant API as riders.Service
    participant Redis as Redis
    participant PG as Postgres
    participant Sweep as OfflineSweeper (5s)

    Rider->>API: POST /api/riders/:id/location {lat, lng}
    API->>Redis: TxPipelined: GEOADD (clamped +-85.0511) + HSET pos (exact lat/lng, server ts ms) + SET ping EX 60 GET
    alt GET returned "1" (steady state)
        Note over API,PG: zero Postgres queries
    else GET returned nil (was offline or key lost)
        API->>PG: CTE: UPDATE riders SET is_online=true, online_epoch=online_epoch+1 WHERE id & city_id + DELETE rider_geo_cleanup
        alt row count != 1 (unknown rider or foreign city)
            API->>Redis: UndoPing (ZREM geo + DEL pos + DEL ping) on detached 2s ctx
            API-->>Rider: 401 UNAUTHORIZED
        else Postgres error
            API->>Redis: ClearPing (DEL ping only) so next ping retries MarkOnline
            API-->>Rider: 500 INTERNAL_ERROR
        end
    end
    API->>Redis: pipeline SMEMBERS orders_of + HGETALL ordergeo -> PUBLISH location & eta
    API-->>Rider: 204 No Content

    Sweep->>PG: retry pending rider_geo_cleanup rows
    Sweep->>Redis: Lua RemoveFromGeoIfPingMissing (ZREM only if ping key absent)
    Sweep->>PG: DELETE cleared rider_geo_cleanup rows
    Sweep->>PG: batch SELECT id, city_id, online_epoch FROM riders WHERE is_online=true
    Sweep->>Redis: pipelined EXISTS ping:{id}
    loop each rider with missing ping
        Sweep->>PG: CTE: UPDATE riders SET is_online=false WHERE id & is_online=true & online_epoch=expected + INSERT rider_geo_cleanup
        alt CAS matched (1 row)
            Sweep->>Redis: ZREM geo:riders:{city_id} {id} (pos: kept intact for lease checks)
            Sweep->>PG: DELETE rider_geo_cleanup row
        else CAS missed (concurrent ping incremented online_epoch)
            Note over Sweep,Redis: keep rider in GEO set
        end
    end
```

### 3.3 Live Tracking SSE & Reconnect Resnapshot

Each API process holds one shared `PSUBSCRIBE events:order:*` connection inside `tracking.Bridge`. Clients register in the in-memory `Hub` **before** reading their initial snapshot so concurrent updates are never lost. Using `ChannelWithSubscriptions()` detects `go-redis`'s silent internal reconnects and triggers `Hub.RequestResnapshot()`.

```mermaid
sequenceDiagram
    participant Client as Tracking Client
    participant SSE as httpapi sseHandler
    participant Hub as tracking.Hub (buf 64)
    participant Bridge as tracking.Bridge
    participant Redis as Redis Pub/Sub & Hashes
    participant PG as Postgres

    Client->>SSE: GET /api/orders/:id/track
    SSE->>Hub: 1. Subscribe(orderID) BEFORE reading snapshot
    SSE->>PG: 2. GetOrder (authz + order state + active rider_id)
    alt unauthorized / missing
        SSE->>Hub: Unsubscribe
        SSE-->>Client: JSON 403 / 404 (before SSE headers)
    else authorized
        SSE->>Redis: read pos:{rider_id} and ordergeo:{order_id}
        Note over SSE: ETA uses Postgres order.Status (not cached geo.Status)
        SSE-->>Client: 200 text/event-stream (status, optional assignment/location/eta)
        Redis-->>Bridge: PUBLISH events:order:{id} (status / assignment / location / eta)
        Bridge->>Hub: Publish(orderID, event)
        alt subscriber buffer full (64 events)
            Hub-->>SSE: signal Resnapshot (never blocks bridge)
        else space available
            Hub-->>SSE: deliver event -> flush SSE frame
        end
        Note over Bridge,Redis: on TCP drop, go-redis reconnects internally and emits Subscription{Kind:"psubscribe"}
        Bridge->>Hub: RequestResnapshot()
        Hub-->>SSE: signal Resnapshot -> re-authz + re-read PG/Redis snapshot
        Note over SSE,Client: ": keepalive" comment every 15s (SSE_KEEPALIVE_SECONDS)
    end
```

### 3.4 Payment Webhook Processing

```mermaid
flowchart LR
    Req["POST /api/payments/webhook"] --> Parse["Parse X-Signature (t, v1)"]
    Parse -->|"malformed"| E400["400 VALIDATION_ERROR"]
    Parse --> Skew{"abs(now - t) <= 300s?"}
    Skew -->|"no"| E401a["401 UNAUTHORIZED"]
    Skew -->|"yes"| HMAC["hmac.Equal(v1, HMAC-SHA256(secret, t + '.' + rawBody))"]
    HMAC -->|"mismatch"| E401b["401 UNAUTHORIZED"]
    HMAC -->|"ok"| Tx["PG Tx: lock order FOR UPDATE (succeeded/failed only)"]
    Tx --> Ins["INSERT webhook_events (event_id PK)"]
    Ins -->|"23505 unique violation"| Dup["Rollback + separate tx: duplicate_count+1 -> 200 DUPLICATE"]
    Ins -->|"payment.succeeded on PLACED"| App["INSERT payments (amount_matches) + PLACED->ACCEPTED + outbox RESTAURANT_ORDER_RECEIVED -> 200 APPLIED"]
    Ins -->|"payment.failed on PLACED"| Fail["PLACED->CANCELLED (PAYMENT_FAILED), no outbox -> 200 PAYMENT_FAILED"]
    Ins -->|"non-PLACED / missing order / other type"| Noop["No other writes -> 200 ILLEGAL_STATE / ORPHAN_ORDER / UNSUPPORTED_TYPE"]
```

---

## 4. State Machines

### 4.1 Order Lifecycle

Assignment is data (`orders.active_assignment_id`), not an order status — an order remains `READY` while being offered and accepted. `DELIVERED` and `CANCELLED` are terminal.

```mermaid
stateDiagram-v2
    [*] --> PLACED: POST /api/orders (customer, Idempotency-Key)
    PLACED --> ACCEPTED: payment.succeeded webhook (system only)
    PLACED --> CANCELLED: customer cancel / payment.failed / unpaid_expiry
    ACCEPTED --> READY: restaurant (owner) + upsert dispatch_state
    ACCEPTED --> CANCELLED: customer (owner) / admin
    READY --> PICKED_UP: assigned rider (ownership fence)
    READY --> CANCELLED: customer (owner) / admin
    PICKED_UP --> DELIVERED: assigned rider (ownership fence)
    PICKED_UP --> CANCELLED: customer (owner) / admin
    DELIVERED --> [*]
    CANCELLED --> [*]
```

| From | To | Actor / Trigger | Guard & Side Effects |
|---|---|---|---|
| `PLACED` | `ACCEPTED` | System (`payment.succeeded`) | **Only** path to `ACCEPTED`; inserts `payments` (`amount_matches`) + outbox `RESTAURANT_ORDER_RECEIVED` (`A1`, `A7`) |
| `PLACED` | `CANCELLED` | Customer (`CUSTOMER_REQUEST`), System (`PAYMENT_FAILED` / `PAYMENT_TIMEOUT`) | No outbox rows (restaurant never engaged, payment unconfirmed/failed; `A3`, `A10`) |
| `ACCEPTED` | `READY` | Restaurant (owner) | Conditional update + upsert `dispatch_state`; post-commit `XADD dispatch:ready` |
| `ACCEPTED` | `CANCELLED` | Customer (`CUSTOMER_REQUEST`), Admin (`ADMIN_REQUEST`) | Outbox: `RESTAURANT_ORDER_CANCELLED` + `CUSTOMER_REFUND_REQUESTED` (`A2`, `A12`) |
| `READY` | `PICKED_UP` | Rider (fenced) | Order lock + `active_assignment_id` join (`ACTIVE`, `rider_id == jwt.sub`); Lua-guarded `ordergeo.status = PICKED_UP` |
| `READY` | `CANCELLED` | Customer / Admin | Revokes active offer (`ORDER_CANCELLED`) & active assignment; clears `active_assignment_id`; outbox for restaurant, refund, and rider if assigned |
| `PICKED_UP` | `DELIVERED` | Rider (fenced) | Same ownership fence (`PICKED_UP` only, never `READY`); marks assignment `COMPLETED` (keeps `active_assignment_id` linked); clears tracking keys |
| `PICKED_UP` | `CANCELLED` | Customer / Admin | Revokes active assignment; clears `active_assignment_id`; outbox for restaurant, refund, and rider |

### 4.2 Offer & Assignment Lifecycle

```mermaid
stateDiagram-v2
    state "Offer Lifecycle" as OfferSM {
        [*] --> OFFERED: CreateOffer (ACTIVE + OFFERED < capacity)
        OFFERED --> ACCEPTED: AcceptOffer (within 30s TTL)
        OFFERED --> EXPIRED: OfferExpirySweeper (1s) or lazy accept past expires_at
        OFFERED --> REVOKED_CANCEL: Order cancelled (revoke_reason = ORDER_CANCELLED)
        OFFERED --> REVOKED_CAP: Accept capacity anomaly (revoke_reason = CAPACITY)
    }

    state "Assignment Lifecycle" as AssignSM {
        [*] --> ACTIVE: Created atomically with Offer ACCEPTED
        ACTIVE --> COMPLETED: Order DELIVERED (no lease after PICKED_UP)
        ACTIVE --> REVOKED_ORDER: Order cancelled (READY or PICKED_UP)
        ACTIVE --> REVOKED_LEASE: LeaseSweeper (READY only, pos.ts > 240s or fallback > 900s)
    }
```

**Ownership fence (built in `orders.Store.RiderTransition`)**: Riders never receive or submit an assignment ID or token. Every rider transition locks `orders` (`FOR UPDATE`), locks the row referenced by `orders.active_assignment_id`, verifies `assignment.order_id == order.id`, `assignment.rider_id == jwt.sub`, and `assignment.status == 'ACTIVE'`, checks source status, and runs a conditional `UPDATE ... WHERE id = $1 AND status = $from AND active_assignment_id = $aid` (`RowsAffected() == 1`). Unassigned or revoked riders receive `409 CONFLICT` before source status is inspected. Duplicate `PICKED_UP`/`DELIVERED` from the assigned rider returns `409 ILLEGAL_TRANSITION`.

**Lease heartbeat rule (`LeaseSweeper`)**: Location ping `pos:{rider_id}.ts` (server receive time in Unix ms) is the lease heartbeat on `READY` orders only. If `pos:` exists in Redis, revoke only when `now - ts > ASSIGNMENT_LEASE_SECONDS` (`240s`). If `pos:` is missing from Redis, fall back to `assignments.lease_expires_at < now()` (`900s`, set once at accept and never renewed). After `PICKED_UP`, no lease runs (`A5`).

**Re-offer cooldown (`WorkerStore.LoadCooldownRiders`)**: A rider is skipped for an order only when their latest ended offer for that order is `EXPIRED` or their latest ended assignment for that order is `REVOKED`, and `ended_at` is within `OFFER_RETRY_COOLDOWN_SECONDS` (`90s`). `REVOKED(CAPACITY)` and `COMPLETED` never trigger cooldown.

---

## 5. Postgres Data Model

All migrations live in `db/migrations/` and run at **Read Committed** isolation.

### 5.1 Entity-Relationship Diagram

```mermaid
erDiagram
    cities ||--o{ customers : "has"
    cities ||--o{ restaurants : "has"
    cities ||--o{ riders : "has"
    cities ||--o{ orders : "scopes"
    cities ||--o{ rider_geo_cleanup : "scopes"

    customers ||--o{ orders : "places"
    restaurants ||--o{ orders : "prepares"
    riders ||--o| rider_geo_cleanup : "pending GEO removal"

    orders ||--|{ order_items : "contains (CASCADE)"
    orders ||--o| dispatch_state : "tracks backoff/enqueue"
    orders ||--o{ offers : "offered via"
    orders ||--o{ assignments : "assigned via"
    orders |o--o| assignments : "active_assignment_fk (id, order_id)"
    orders ||--o{ payments : "paid by"

    riders ||--o{ offers : "receives"
    riders ||--o{ assignments : "fulfills"

    webhook_events ||--o| payments : "applied as"

    cities {
        UUID id PK
        TEXT name UK
        TIMESTAMPTZ created_at
    }
    customers {
        UUID id PK
        UUID city_id FK
        TEXT name
        TIMESTAMPTZ created_at
    }
    restaurants {
        UUID id PK
        UUID city_id FK
        TEXT name
        DOUBLE lat
        DOUBLE lng
        TIMESTAMPTZ created_at
    }
    riders {
        UUID id PK
        UUID city_id FK
        INT capacity "CHECK > 0"
        BOOLEAN is_online
        BIGINT online_epoch "CAS token"
        TEXT phone "nullable, support A5"
        TIMESTAMPTZ created_at
    }
    rider_geo_cleanup {
        UUID rider_id PK, FK
        UUID city_id FK
        TIMESTAMPTZ created_at
    }
    orders {
        UUID id PK
        UUID city_id FK
        UUID restaurant_id FK
        UUID customer_id FK
        TEXT idempotency_key "UNIQUE(customer_id, idempotency_key)"
        TEXT request_hash "canonical SHA-256"
        TEXT status "PLACED|ACCEPTED|READY|PICKED_UP|DELIVERED|CANCELLED"
        TEXT cancel_reason "CUSTOMER|ADMIN|PAYMENT_TIMEOUT|PAYMENT_FAILED"
        NUMERIC total "NUMERIC(12,2)"
        DOUBLE delivery_lat
        DOUBLE delivery_lng
        TIMESTAMPTZ payment_due_at
        BIGINT fencing_token "audit generation counter"
        UUID active_assignment_id FK "composite FK with id"
        TIMESTAMPTZ placed_at
        TIMESTAMPTZ accepted_at
        TIMESTAMPTZ ready_at
        TIMESTAMPTZ picked_up_at
        TIMESTAMPTZ delivered_at
        TIMESTAMPTZ cancelled_at
        TIMESTAMPTZ created_at
        TIMESTAMPTZ updated_at
    }
    order_items {
        UUID order_id PK, FK
        INT seq PK
        TEXT item_id
        TEXT name
        INT qty "CHECK > 0"
        NUMERIC unit_price "NUMERIC(12,2)"
    }
    dispatch_state {
        UUID order_id PK, FK
        INT attempt
        TIMESTAMPTZ last_enqueued_at
        TIMESTAMPTZ next_attempt_at
    }
    offers {
        UUID id PK
        UUID order_id FK
        UUID rider_id FK
        TEXT status "OFFERED|ACCEPTED|EXPIRED|REVOKED"
        TEXT revoke_reason "ORDER_CANCELLED|CAPACITY"
        TIMESTAMPTZ created_at
        TIMESTAMPTZ expires_at
        TIMESTAMPTZ accepted_at
        TIMESTAMPTZ ended_at
    }
    assignments {
        UUID id PK
        UUID order_id FK
        UUID rider_id FK
        BIGINT fencing_token
        TEXT status "ACTIVE|COMPLETED|REVOKED"
        TIMESTAMPTZ lease_expires_at "fallback only"
        TIMESTAMPTZ created_at
        TIMESTAMPTZ ended_at
    }
    webhook_events {
        TEXT event_id PK
        TEXT type
        TEXT order_id "TEXT, nullable for orphans"
        TEXT outcome "APPLIED|PAYMENT_FAILED|ORPHAN_ORDER|ILLEGAL_STATE|UNSUPPORTED_TYPE"
        INT duplicate_count
        TIMESTAMPTZ received_at
    }
    payments {
        TEXT event_id PK, FK
        UUID order_id FK
        NUMERIC amount "NUMERIC(12,2)"
        BOOLEAN amount_matches "amount = orders.total"
        TIMESTAMPTZ applied_at
    }
    notifications_outbox {
        BIGSERIAL id PK
        TEXT recipient_type "restaurant|customer|rider"
        UUID recipient_id
        TEXT type "RECEIVED|CANCELLED|REFUND|RIDER_REVOKED"
        JSONB payload
        TIMESTAMPTZ created_at
        TIMESTAMPTZ sent_at
    }
    schema_migrations {
        INT version PK
        TEXT name
        TIMESTAMPTZ applied_at
    }
```

### 5.2 Migrations, Constraints & Indexes

| Migration | Table(s) | Key Constraints & Indexes |
|---|---|---|
| `0001_core.sql` | `cities`, `customers`, `restaurants`, `riders`, `orders`, `order_items`, `dispatch_state` | `cities.name UNIQUE`; `riders.capacity > 0`, `riders_city_online_idx (city_id, is_online)` (no `last_ping_at`); `orders`: `UNIQUE (customer_id, idempotency_key)`, `orders_status_city_idx (status, city_id)`, partial `orders_payment_sweep_idx (payment_due_at) WHERE status = 'PLACED'`, `orders_idem_lookup_idx (idempotency_key)`; `order_items`: `PK (order_id, seq)`, `qty > 0`, `ON DELETE CASCADE` |
| `0002_offers_assignments.sql` | `offers`, `assignments` + FK on `orders` | Partial `one_active_offer_per_order UNIQUE (order_id) WHERE status = 'OFFERED'`, `offers_sweep_idx (expires_at) WHERE status = 'OFFERED'`, `offers_order_idx (order_id, ended_at DESC)`, `offers_rider_idx (rider_id, status)`; partial `one_active_assignment_per_order UNIQUE (order_id) WHERE status = 'ACTIVE'`, `assignments_rider_active_idx (rider_id) WHERE status = 'ACTIVE'`, `assignments_order_idx (order_id, ended_at DESC)`; `assignments_id_order_uk UNIQUE (id, order_id)` + non-deferrable composite FK `orders_active_assignment_fk (active_assignment_id, id) REFERENCES assignments (id, order_id)` |
| `0003_payments.sql` | `webhook_events`, `payments` | `webhook_events.event_id PK` (dedupe key), `order_id TEXT` (orphan/unsupported events have no FK); `payments.event_id PK FK -> webhook_events`, `amount_matches BOOLEAN` |
| `0004_outbox.sql` | `notifications_outbox` | `id BIGSERIAL PK`, CHECKs on `recipient_type` and `type` (`RESTAURANT_ORDER_RECEIVED`, `RESTAURANT_ORDER_CANCELLED`, `CUSTOMER_REFUND_REQUESTED`, `RIDER_ORDER_REVOKED`), partial `outbox_unsent_idx (id) WHERE sent_at IS NULL` |
| `0005_rider_geo_cleanup.sql` | `rider_geo_cleanup` | `rider_id UUID PK FK -> riders(id) ON DELETE CASCADE`, `city_id FK -> cities(id)` (durable queue for retrying Redis `ZREM` after offline CAS) |
| (auto-created) | `schema_migrations` | Created by `postgres.Migrate` under session advisory lock `0x746f6d61746f4d47` |

### 5.3 Global Lock Order & Invariant Matrix

Every transaction that acquires multiple row locks strictly follows:

**`order -> offer -> rider -> assignment`**

No transaction locks two orders or two riders. In `AcceptOffer`, immutable `offers.order_id` is read unlocked first so the `orders` lock is always acquired before `offers`.

| Invariant | Enforcement Mechanism |
|---|---|
| One order never has two riders | `one_active_assignment_per_order` partial unique index; `orders FOR UPDATE` + conditional `UPDATE ... WHERE status='READY' AND active_assignment_id IS NULL`; composite FK `orders_active_assignment_fk` |
| One active offer per order | `one_active_offer_per_order` partial unique index + `orders FOR UPDATE` in `CreateOffer` |
| Rider never exceeds capacity | `riders FOR UPDATE` + `COUNT(ACTIVE) + COUNT(OFFERED) < capacity` in `CreateOffer`; re-checked (`COUNT(ACTIVE) < capacity`) in `AcceptOffer` (commits `REVOKED(CAPACITY)` on anomaly) |
| Legal transitions only | Service transition table + conditional `UPDATE ... WHERE status = $from` checking `RowsAffected() == 1` |
| Idempotent order creation | Required `Idempotency-Key`, `UNIQUE (customer_id, idempotency_key)`, canonical SHA-256 `request_hash` (`409 IDEMPOTENCY_KEY_REUSED` on body mismatch) |
| Idempotent webhooks | `webhook_events.event_id PK` committed in the same transaction as the order transition; `23505` rolls back and increments `duplicate_count` separately |
| Cancel evicts rider | Single tx (`order -> offer -> assignment`) sets `CANCELLED`, clears `active_assignment_id`, revokes offer/assignment, writes outbox rows |
| Online flag matches pings | `online_epoch` CAS on offline sweep + unconditional epoch bump on `MarkOnline` + durable `rider_geo_cleanup` with Lua retry guard |
| No lost dispatch work | `dispatch_state` upserted in `MarkReady`, `OfferExpiryStore.ExpireOffer`, and `LeaseStore.RevokeExpiredAssignment`; `Reconciler` + `XAUTOCLAIM` self-heal |
| No deadlocks | Global lock order `order -> offer -> rider -> assignment` across all stores and sweeps |

---

## 6. Redis Hot-Path Data Model

| Key Pattern | Type | Value / Fields | TTL | Written By | Read / Deleted By |
|---|---|---|---|---|---|
| `geo:riders:{city_id}` | GEO (sorted set) | Member: `rider_id`; longitude + Web-Mercator-clamped latitude (`+-85.05112878`) | None | `RecordPing` (`GEOADD`) | `DispatchConsumer` (`GEOSEARCH ASC`, unbounded); `OfflineSweeper` (`ZREM` / Lua retry); `UndoPing` |
| `ping:{rider_id}` | STRING | `"1"` | `RIDER_OFFLINE_SECONDS` (`60s`) | `RecordPing` (`SET ... EX 60 GET`), eval seed | `DispatchConsumer` (`MGET`), `OfflineSweeper` (`EXISTS` pipeline), `ClearPing`/`UndoPing` |
| `pos:{rider_id}` | HASH | `lat`, `lng` (exact unclamped), `ts` (server receive time, Unix ms) | None | `RecordPing` (`HSET`) | `LeaseSweeper` (`ts` heartbeat), `sseHandler` snapshot, `support.Service`, `UndoPing` |
| `orders_of:rider:{rider_id}` | SET | Member: `order_id` UUIDs currently served by rider | None | `OfferService` post-accept (`SADD`), `ChannelRebuildSweeper` | `riders.Service` (`SMEMBERS` on ping), `LeaseSweeper` (`SREM`), `orders.Service` on cancel/deliver, `ChannelRebuildSweeper` (`SCAN` + prune) |
| `ordergeo:{order_id}` | HASH | `rest_lat`, `rest_lng`, `dest_lat`, `dest_lng`, `status` | `7200s` (refreshed on `PICKED_UP` and rebuild) | `OfferService` post-accept, `ChannelRebuildSweeper`, `orders.Service` (`PICKED_UP` Lua) | `riders.Service` (`HGETALL` pipeline on ping), `sseHandler` snapshot, `orders.Service` (`DEL` on cancel/deliver), `ChannelRebuildSweeper` (`SCAN` + prune) |
| `dispatch:ready` | STREAM | Fields: `order_id`, `city_id`; consumer group `workers` (created at `"0"` with `MKSTREAM`) | None (no `MAXLEN` trim yet) | `orders` handler (`READY`), `OfferService`, `OfferExpirySweeper`, `LeaseSweeper`, `Reconciler` | `DispatchConsumer` (`XREADGROUP`, `XAUTOCLAIM`, `XACK`) |
| `events:order:{order_id}` | PUB/SUB | JSON `{type, data}` where `type` is `status`, `assignment`, `location`, or `eta` | n/a | `orders.Service`, `payments.Service`, `OfferService`, `LeaseSweeper`, `UnpaidExpirySweeper`, `riders.Service` | `tracking.Bridge` (`PSUBSCRIBE events:order:*`) -> `tracking.Hub` -> SSE clients |

**Atomic Redis Lua scripts**
1. **`RemoveFromGeoIfPingMissing`** (`internal/platform/redis/location.go`): Checks `EXISTS ping:{rider_id}`; executes `ZREM geo:riders:{city_id} {rider_id}` only when absent, ensuring retried offline cleanups never evict a rider who pinged back online.
2. **`UpdateOrderGeoStatus`** (`internal/platform/redis/tracking.go`): Checks `EXISTS ordergeo:{order_id}` before running `HSET status` and `EXPIRE 7200`, preventing creation of a partial hash missing coordinates.

---

## 7. HTTP Surface, Auth & Support Pipeline

### 7.1 Routes (`internal/httpapi/router.go`)

All error responses use `{"error":{"code":"...","message":"..."}}` (including unmatched paths and unsupported HTTP methods, which return JSON `404`).

| Route | Auth | Purpose |
|---|---|---|
| `GET /healthz` | None | Liveness probe (`200`, empty body; `A14`) |
| `GET /docs`, `GET /docs/openapi.json` | None | Hand-written OpenAPI 3.0.3 spec and docs UI |
| `POST /api/orders` | JWT `customer` | Idempotent order create; requires `Idempotency-Key` (`201` first, `200` replay, `409` body mismatch) |
| `GET /api/orders/{id}` | JWT `customer\|restaurant\|rider\|admin` | Order read (`ACTIVE` assignment join only; delivering rider gets `403` after `DELIVERED`) |
| `POST /api/orders/{id}/status` | JWT (per transition table) | `READY` (restaurant), `PICKED_UP`/`DELIVERED` (assigned rider via fence), `CANCELLED` (customer/admin; `CANCEL` accepted as alias) |
| `GET /api/orders/{id}/track` | JWT (same as `GET /api/orders/{id}`) | SSE stream: `status`, `assignment`, `location`, `eta`, `: keepalive` every `15s` |
| `POST /api/riders/{id}/location` | JWT `rider` (self) | 5s ping ingestion (`204`); Redis-first, Postgres only on offline->online transition |
| `GET /api/riders/{id}/offers` | JWT `rider` (self) | Active unexpired offers (`{"offers":[{"offer_id","order_id"}]}`) |
| `POST /api/riders/{id}/offers/{offerId}/accept` | JWT `rider` (self) | Transactional offer accept (`200` or `409` with `OFFER_EXPIRED` / `OFFER_REVOKED` / `CAPACITY_EXCEEDED`) |
| `POST /api/payments/webhook` | `X-Signature` HMAC-SHA256 | Verified raw-body webhook (`t=<unix>,v1=<hex>`, skew `<= 300s`); always returns `200` once verified |
| `POST /api/support/ask` | JWT `customer\|admin` | Deterministic tool-grounded order Q&A and delay classification (`A5`, `A6`) |
| `POST /api/eval/actors` | None (`EVAL_ENABLED=true` only) | Seeds riders (online within 500 m of `near`), restaurants, customers in one shared eval city with 24h JWTs (`A9`) |
| `POST /api/eval/admin` | None (`EVAL_ENABLED=true` only) | Issues 48h JWT for fixed admin UUID `a0000000-0000-4000-8000-000000000001` (`A13`) |

**Auth model (`internal/auth/jwt.go`)**: HS256 JWT carrying `sub`, `role`, `city` (required for non-admin, empty for admin), and `exp`. Actor TTL is `24h`; admin TTL is `48h`. No login endpoint or refresh token exists.

### 7.2 Deterministic Support Tool Pipeline (`internal/support/service.go`)

```mermaid
flowchart LR
    Ask["POST /api/support/ask {order_id, question}"] --> Norm["NormalizeQuery (UUID vs idempotency key; intent: WHY_LATE > RIDER_CONTACT > WHERE_IS_ORDER > UNKNOWN)"]
    Norm --> T1["Tool 1: get_order (customer-scoped if non-admin)"]
    T1 -->|"missing / foreign"| NoData["200: No data found for order ..."]
    T1 -->|"ambiguous admin key"| Ambig["200: Multiple orders match idempotency key ..."]
    T1 --> T2["Tool 2: get_assignment (only if active_assignment_id set)"]
    T2 --> T3["Tool 3: get_rider_position (Redis pos:, if ACTIVE)"]
    T3 --> T4["Tool 4: get_delay_cause (pure rules using RIDER_OFFLINE_SECONDS)"]
    T4 --> Fmt["formatAnswer (strictly from tool outputs; phone shown on PICKED_UP or contact intent)"]
```

Delay reasons: `payment_pending` (`PLACED`), `kitchen_slow` (`ACCEPTED`), `waiting_for_rider` (`READY`, unassigned), `rider_offline` (`READY`, assigned, stale/missing `pos:`), `rider_unreachable_post_pickup` (`PICKED_UP`, stale/missing `pos:`), `not_delivered` (`READY`/`PICKED_UP` with fresh `pos:`), or `""` (terminal).

---

## 8. Background Worker Loops & Crash Recovery

All 8 loops run in `worker` and `all` roles alongside `workerCount` (`WORKER_COUNT`, default `4`) `dispatch:ready` consumer goroutines. Base multiplier is `SWEEP_INTERVAL_MS` (default `1000ms`).

| Loop | Default Interval | Batch / Cursor | Lock / Strategy | Responsibility |
|---|---|---|---|---|
| `OfferExpirySweeper` | `1s` | `500`, keyset `(expires_at, id)` | `order -> offer` | Marks expired `OFFERED` rows `EXPIRED`; durably resets `dispatch_state` in same tx if `READY`/unassigned; best-effort `XADD` |
| `Reconciler` | `3s` | `500`, `30s` re-enqueue cooldown | Unlocked scan; `MarkEnqueued` uses pre-`XADD` DB `listedAt` + `GREATEST` | Durability backstop for `dispatch:ready`; picks up lost `XADD`s, deferred backoff deadlines, and direct-SQL `READY` orders |
| `OfflineSweeper` | `5s` | `500`, keyset `id` | `online_epoch` CAS CTE + `rider_geo_cleanup` | Retries pending Lua-guarded `ZREM`s, checks `ping:*` in Redis pipelines, marks silent riders offline (`is_online=false`) |
| `LeaseSweeper` | `5s` | `500`, keyset `id` | `order -> assignment` | Revokes `ACTIVE` assignments on `READY` orders when `now - pos.ts > 240s` (or DB `lease_expires_at < now()` if `pos:` missing); writes `RIDER_ORDER_REVOKED`, durably resets `dispatch_state`, cleans `orders_of:`, publishes, re-enqueues |
| `OutboxSweeper` | `5s` | `100`, `id ASC` | `FOR UPDATE SKIP LOCKED` | Delivers unsent `notifications_outbox` rows via `NoopSender` and sets `sent_at = now()` (`A1`–`A4`) |
| `UnpaidExpirySweeper` | `10s` | `500`, keyset `(payment_due_at, id)` | Conditional single-row `UPDATE` | Cancels overdue `PLACED` orders with `PAYMENT_TIMEOUT` (no outbox rows) and publishes `status` (`A3`, `A10`) |
| `ChannelRebuildSweeper` | `30s` | Redis `SCAN` hint `200` | Ownership-scoped + active re-check | Rebuilds `orders_of:`/`ordergeo:` from `ACTIVE` assignments (refreshing `7200s` TTL) and prunes stale keys owned by this DB regardless of age |
| `Worker.RunReclaimer` | `30s` | `XAUTOCLAIM` batch `100`, min-idle `60s` | Replays through idempotent `ProcessJob` | Reclaims unACKed messages left in the PEL after worker crash or transient DB/Redis error |

**Note on `cmd/tomato-sim`**: `cmd/tomato-sim` implements `docs/PLAN.md` task T28. It drives orders end-to-end through the public HTTP API with signed payment webhooks and random-walking riders, then verifies the §5 invariants in Postgres inside a read-only snapshot. It is a standalone tool (`go run ./cmd/tomato-sim`) and is not part of the `cmd/tomato` server binary.

For why each mechanism was chosen over alternatives, and the concrete limits/scaling path, see [TRADE_OFFS.md](./TRADE_OFFS.md).
