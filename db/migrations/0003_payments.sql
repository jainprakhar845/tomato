CREATE TABLE webhook_events (
  event_id        TEXT PRIMARY KEY,             -- dedupe key
  type            TEXT NOT NULL,
  order_id        TEXT,                         -- TEXT: orphan events have no order to reference
  outcome         TEXT NOT NULL CHECK (outcome IN ('APPLIED','PAYMENT_FAILED','ORPHAN_ORDER','ILLEGAL_STATE','UNSUPPORTED_TYPE')),
  duplicate_count INT NOT NULL DEFAULT 0,       -- incremented for each replayed delivery
  received_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE payments (
  event_id       TEXT PRIMARY KEY REFERENCES webhook_events(event_id),
  order_id       UUID NOT NULL REFERENCES orders(id),
  amount         NUMERIC(12,2) NOT NULL,
  amount_matches BOOLEAN NOT NULL,              -- amount = orders.total at apply time (A7)
  applied_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);
