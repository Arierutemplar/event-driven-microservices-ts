-- Consulta analítica por tenant, tipo y tiempo.
-- event_type es el "type" del contrato HTTP y created_at es el "timestamp".
CREATE INDEX IF NOT EXISTS idx_events_tenant_type_timestamp
    ON events (tenant_id, event_type, created_at);
