ALTER TABLE offers
  ADD COLUMN IF NOT EXISTS created_at TIMESTAMPTZ NOT NULL DEFAULT now();

CREATE INDEX IF NOT EXISTS idx_offers_pending_expires
  ON offers(expires_at) WHERE status = 'PENDING';

CREATE INDEX IF NOT EXISTS idx_offers_rider_pending
  ON offers(rider_id, expires_at) WHERE status = 'PENDING';

CREATE INDEX IF NOT EXISTS idx_orders_ready_unassigned
  ON orders(ready_at) WHERE status = 'READY' AND rider_id IS NULL;
