CREATE TABLE rider_geo_cleanup (
  rider_id   UUID PRIMARY KEY REFERENCES riders(id) ON DELETE CASCADE,
  city_id    UUID NOT NULL REFERENCES cities(id),
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
