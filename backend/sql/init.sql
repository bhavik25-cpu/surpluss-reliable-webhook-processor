CREATE TABLE IF NOT EXISTS webhook_events (
  id BIGSERIAL PRIMARY KEY,
  event_id TEXT NOT NULL UNIQUE,
  payload JSONB NOT NULL,
  status TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending','processing','succeeded','failed')),
  attempts_in_cycle INTEGER NOT NULL DEFAULT 0,
  total_attempts INTEGER NOT NULL DEFAULT 0,
  max_attempts INTEGER NOT NULL DEFAULT 5,
  next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  locked_by TEXT,
  locked_until TIMESTAMPTZ,
  last_error TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS webhook_events_claim_idx
  ON webhook_events(status, next_attempt_at, locked_until);
CREATE TABLE IF NOT EXISTS processed_orders (
  id BIGSERIAL PRIMARY KEY,
  order_id TEXT NOT NULL,
  event_id TEXT NOT NULL UNIQUE REFERENCES webhook_events(event_id),
  processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE TABLE IF NOT EXISTS webhook_attempts (
  id BIGSERIAL PRIMARY KEY,
  event_id TEXT NOT NULL REFERENCES webhook_events(event_id),
  attempt_number INTEGER NOT NULL,
  worker_id TEXT NOT NULL,
  started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  finished_at TIMESTAMPTZ,
  result TEXT NOT NULL DEFAULT 'running' CHECK (result IN ('running','succeeded','retrying','failed')),
  error TEXT
);
CREATE INDEX IF NOT EXISTS webhook_attempts_event_idx
  ON webhook_attempts(event_id, attempt_number);
