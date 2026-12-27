CREATE TABLE IF NOT EXISTS dispatch_batches (
  id UUID PRIMARY KEY,
  rider_id UUID NOT NULL REFERENCES users(id),
  status TEXT NOT NULL CHECK (status IN ('PENDING','ACCEPTED','EXPIRED','CANCELLED')),
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_dispatch_batches_rider_status
  ON dispatch_batches(rider_id, status);

ALTER TABLE offers
  ADD COLUMN IF NOT EXISTS batch_id UUID REFERENCES dispatch_batches(id),
  ADD COLUMN IF NOT EXISTS accept_called_at TIMESTAMPTZ;

CREATE INDEX IF NOT EXISTS idx_offers_batch_id
  ON offers(batch_id) WHERE batch_id IS NOT NULL;
