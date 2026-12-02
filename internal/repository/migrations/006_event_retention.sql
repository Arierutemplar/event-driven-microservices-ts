-- Historical rows start their retention period at migration time; created_at is client supplied.
ALTER TABLE events ADD COLUMN IF NOT EXISTS ingested_at TIMESTAMPTZ NOT NULL DEFAULT now();
CREATE INDEX IF NOT EXISTS idx_events_ingested_at_id ON events (ingested_at, id);
CREATE INDEX IF NOT EXISTS idx_events_tenant_id ON events (tenant_id, id);
