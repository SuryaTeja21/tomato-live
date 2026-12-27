ALTER TABLE orders
  ADD COLUMN IF NOT EXISTS delivery_pin_hash TEXT,
  ADD COLUMN IF NOT EXISTS delivery_pin_salt TEXT,
  ADD COLUMN IF NOT EXISTS delivery_pin_expires_at TIMESTAMPTZ,
  ADD COLUMN IF NOT EXISTS delivery_pin_attempts INT NOT NULL DEFAULT 0 CHECK (delivery_pin_attempts >= 0);
