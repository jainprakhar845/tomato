CREATE TABLE offers (
  id            UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  order_id      UUID NOT NULL REFERENCES orders(id),
  rider_id      UUID NOT NULL REFERENCES riders(id),
  status        TEXT NOT NULL CHECK (status IN ('OFFERED','ACCEPTED','EXPIRED','REVOKED')),
  revoke_reason TEXT CHECK (revoke_reason IS NULL OR revoke_reason IN ('ORDER_CANCELLED','CAPACITY')),
  created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
  expires_at    TIMESTAMPTZ NOT NULL,          -- created_at + OFFER_TTL_SECONDS
  accepted_at   TIMESTAMPTZ,
  ended_at      TIMESTAMPTZ                    -- set when the offer leaves OFFERED; drives the re-offer cooldown
);
CREATE UNIQUE INDEX one_active_offer_per_order ON offers (order_id) WHERE status = 'OFFERED';
CREATE INDEX offers_sweep_idx ON offers (expires_at) WHERE status = 'OFFERED';
CREATE INDEX offers_order_idx ON offers (order_id, ended_at DESC);
CREATE INDEX offers_rider_idx ON offers (rider_id, status);

CREATE TABLE assignments (
  id               UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  order_id         UUID NOT NULL REFERENCES orders(id),
  rider_id         UUID NOT NULL REFERENCES riders(id),
  fencing_token    BIGINT NOT NULL,
  status           TEXT NOT NULL CHECK (status IN ('ACTIVE','COMPLETED','REVOKED')),
  lease_expires_at TIMESTAMPTZ NOT NULL,       -- fallback; used only when the rider's pos: hash is missing
  created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
  ended_at         TIMESTAMPTZ                  -- set on REVOKED/COMPLETED
);
CREATE UNIQUE INDEX one_active_assignment_per_order ON assignments (order_id) WHERE status = 'ACTIVE';
CREATE INDEX assignments_rider_active_idx ON assignments (rider_id) WHERE status = 'ACTIVE';
CREATE INDEX assignments_order_idx ON assignments (order_id, ended_at DESC);

-- orders.active_assignment_id can only point at an assignment of the same order.
ALTER TABLE assignments ADD CONSTRAINT assignments_id_order_uk UNIQUE (id, order_id);
ALTER TABLE orders ADD CONSTRAINT orders_active_assignment_fk
  FOREIGN KEY (active_assignment_id, id) REFERENCES assignments (id, order_id);
