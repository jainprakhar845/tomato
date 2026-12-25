CREATE TABLE cities (
  id         UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  name       TEXT NOT NULL UNIQUE,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE customers (
  id         UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  city_id    UUID NOT NULL REFERENCES cities(id),
  name       TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE restaurants (
  id         UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  city_id    UUID NOT NULL REFERENCES cities(id),
  name       TEXT NOT NULL,
  lat        DOUBLE PRECISION NOT NULL,
  lng        DOUBLE PRECISION NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE riders (
  id           UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  city_id      UUID NOT NULL REFERENCES cities(id),
  capacity     INT      NOT NULL CHECK (capacity > 0),
  is_online    BOOLEAN  NOT NULL DEFAULT false,
  online_epoch BIGINT   NOT NULL DEFAULT 0,  -- compare-and-set token for the online flag (see §8.7)
  phone        TEXT,                         -- shown to the customer by the support agent (A5)
  created_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX riders_city_online_idx ON riders (city_id, is_online);
-- There is no last_ping_at column: freshness lives in Redis.

CREATE TABLE orders (
  id                   UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  city_id              UUID NOT NULL REFERENCES cities(id),
  restaurant_id        UUID NOT NULL REFERENCES restaurants(id),
  customer_id          UUID NOT NULL REFERENCES customers(id),
  idempotency_key      TEXT NOT NULL,
  request_hash         TEXT NOT NULL,          -- hash of the normalized create body (A11)
  status               TEXT NOT NULL CHECK (status IN ('PLACED','ACCEPTED','READY','PICKED_UP','DELIVERED','CANCELLED')),
  cancel_reason        TEXT CHECK (cancel_reason IS NULL OR
                            cancel_reason IN ('CUSTOMER_REQUEST','ADMIN_REQUEST','PAYMENT_TIMEOUT','PAYMENT_FAILED')),
  total                NUMERIC(12,2) NOT NULL DEFAULT 0,
  delivery_lat         DOUBLE PRECISION NOT NULL,
  delivery_lng         DOUBLE PRECISION NOT NULL,
  payment_due_at       TIMESTAMPTZ NOT NULL,
  fencing_token        BIGINT NOT NULL DEFAULT 0,     -- generation counter for audit/outbox payloads
  active_assignment_id UUID,                          -- FK added in 0002
  placed_at            TIMESTAMPTZ NOT NULL DEFAULT now(),
  accepted_at          TIMESTAMPTZ,
  ready_at             TIMESTAMPTZ,
  picked_up_at         TIMESTAMPTZ,
  delivered_at         TIMESTAMPTZ,
  cancelled_at         TIMESTAMPTZ,
  created_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE (customer_id, idempotency_key)
);
CREATE INDEX orders_status_city_idx    ON orders (status, city_id);
CREATE INDEX orders_payment_sweep_idx  ON orders (payment_due_at) WHERE status = 'PLACED';
CREATE INDEX orders_idem_lookup_idx    ON orders (idempotency_key);

CREATE TABLE order_items (
  order_id   UUID NOT NULL REFERENCES orders(id) ON DELETE CASCADE,
  seq        INT  NOT NULL,
  item_id    TEXT,
  name       TEXT,
  qty        INT  NOT NULL CHECK (qty > 0),
  unit_price NUMERIC(12,2) NOT NULL DEFAULT 0,
  PRIMARY KEY (order_id, seq)
);

-- Created in the same transaction as the READY transition (§8.2).
CREATE TABLE dispatch_state (
  order_id         UUID PRIMARY KEY REFERENCES orders(id),
  attempt          INT NOT NULL DEFAULT 0,     -- backoff counter; reset to 0 whenever an offer is created
  last_enqueued_at TIMESTAMPTZ,
  next_attempt_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
