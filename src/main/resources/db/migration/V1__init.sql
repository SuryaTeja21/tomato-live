CREATE TABLE users (
  id UUID PRIMARY KEY,
  role TEXT NOT NULL CHECK (role IN ('CUSTOMER','RESTAURANT','RIDER','ADMIN')),
  email TEXT UNIQUE,
  password_hash TEXT,
  lat DOUBLE PRECISION,
  lng DOUBLE PRECISION
);
-- The CHECK makes over-capacity impossible, even if application code has a bug.
CREATE TABLE riders (
  user_id UUID PRIMARY KEY REFERENCES users(id),
  capacity INT NOT NULL CHECK (capacity > 0),
  active_orders INT NOT NULL DEFAULT 0 CHECK (active_orders >= 0 AND active_orders <= capacity)
);
CREATE TABLE orders (
  id UUID PRIMARY KEY,
  customer_id UUID NOT NULL REFERENCES users(id),
  restaurant_id UUID NOT NULL REFERENCES users(id),
  rider_id UUID REFERENCES users(id),
  status TEXT NOT NULL CHECK (status IN ('PLACED','ACCEPTED','READY','PICKED_UP','DELIVERED','CANCELLED')),
  total NUMERIC(12,2) NOT NULL CHECK (total > 0),
  paid_at TIMESTAMPTZ,
  idempotency_key TEXT NOT NULL,
  request_hash TEXT NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  ready_at TIMESTAMPTZ,
  UNIQUE (customer_id, idempotency_key)
);
CREATE TABLE offers (
  id UUID PRIMARY KEY,
  order_id UUID NOT NULL REFERENCES orders(id),
  rider_id UUID NOT NULL REFERENCES users(id),
  status TEXT NOT NULL CHECK (status IN ('PENDING','ACCEPTED','EXPIRED','CANCELLED')),
  expires_at TIMESTAMPTZ NOT NULL
);
-- At most one live or accepted offer per order.
CREATE UNIQUE INDEX one_active_offer_per_order ON offers(order_id) WHERE status IN ('PENDING','ACCEPTED');
CREATE TABLE webhook_events (id TEXT PRIMARY KEY, received_at TIMESTAMPTZ NOT NULL DEFAULT now());
