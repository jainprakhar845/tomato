-- OUT-OF-BRIEF compensation and notification effects
CREATE TABLE notifications_outbox (
  id             BIGSERIAL PRIMARY KEY,
  recipient_type TEXT NOT NULL CHECK (recipient_type IN ('restaurant','customer','rider')),
  recipient_id   UUID NOT NULL,
  type           TEXT NOT NULL CHECK (type IN ('RESTAURANT_ORDER_RECEIVED','RESTAURANT_ORDER_CANCELLED',
                                               'CUSTOMER_REFUND_REQUESTED','RIDER_ORDER_REVOKED')),
  payload        JSONB NOT NULL,
  created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
  sent_at        TIMESTAMPTZ
);
CREATE INDEX outbox_unsent_idx ON notifications_outbox (id) WHERE sent_at IS NULL;
