CREATE TABLE IF NOT EXISTS tenant_blocks (
    tenant_id TEXT PRIMARY KEY,
    blocked_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
