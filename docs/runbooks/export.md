# Runbook: Parquet export

## Triage

1. Check object-store connectivity and credentials.
2. Inspect export errors and the export watermark.
3. Verify that one exporter replica holds the advisory lock.

## Mitigation

- Restore object-store or PostgreSQL connectivity.
- Replay by leaving `pending_to` intact; the exporter will reuse deterministic keys.
- Investigate object-level failures before advancing the watermark manually.

## Lectura fría

`GET /api/analytics/lake` lista las particiones `year/month/day/tenant` del rango y
decodifica los `.parquet` con `parquet-go`, sin CGO. Con `S3_ENDPOINT` lee el bucket;
si no existe, usa `LAKE_DIR`. Sin ninguno de los dos responde `503`. El índice caliente
de la consulta en PostgreSQL es `idx_events_tenant_type_timestamp` sobre
`(tenant_id, event_type, created_at)`.
