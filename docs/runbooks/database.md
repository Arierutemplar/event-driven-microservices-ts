# Runbook: PostgreSQL

## Triage

1. Check `/ready`, pool saturation and PostgreSQL connectivity.
2. Inspect slow queries and lock waits.
3. Inspect the circuit-breaker transition metrics.

## Mitigation

- Restore database connectivity.
- Pause deployments and migrations.
- Verify replicas, disk capacity and connection limits.

## Retención de eventos

La purga está desactivada por defecto. Configura `EVENT_RETENTION` con una duración Go
(por ejemplo `2160h` para 90 días), `EVENT_RETENTION_INTERVAL` (por defecto `1h`) y
`EVENT_RETENTION_BATCH_SIZE` (1–5000, por defecto 500). Cada réplica borra como máximo
un lote por intervalo, mediante `FOR UPDATE SKIP LOCKED`; monitoriza los logs de errores
y el crecimiento de la tabla. El límite se aplica a `ingested_at`, no al timestamp
aportado por el cliente. Las filas previas a la migración comienzan su plazo al aplicar
la migración. La migración crea índices sin `CONCURRENTLY`: planifica su aplicación para
tablas grandes y vigila bloqueos.

La transacción bloquea el estado de exportación y solo elimina filas con `id <= last_id`
del watermark confirmado de Parquet. Nunca purga el lote pendiente ni filas posteriores.
Sin exportador configurado, el watermark no avanza automáticamente y no se liberará
espacio nuevo; no lo avances manualmente para forzar la purga. Un watermark no prueba
que los objetos sigan existiendo: protege también la retención del bucket
(`S3_LIFECYCLE_DAYS`, ver `data-lifecycle.md`) y valida los respaldos. La purga no
borra objetos S3, colas, cachés ni respaldos. El particionado por mes y el registro
de `schema_version` están en ese mismo runbook.

## Exportación y privacidad

`GET /api/admin/tenant-export?tenant_id=<tenant>` exige el rol global `admin` y emite una
instantánea PostgreSQL repeatable-read en NDJSON. Cada línea de tipo `event` contiene un
evento; la línea final `complete` contiene `records` y `sha256` de los bytes exactos de
las líneas `event`, incluidos sus saltos de línea. La ausencia del manifiesto o una línea
`error` significa exportación incompleta aunque HTTP ya haya respondido `200`. Las
solicitudes se limitan a dos minutos y deben guardarse en almacenamiento protegido.
La salida solo cubre PostgreSQL, no JetStream, Redis, S3 ni respaldos.

`TENANT_GOVERNANCE_ENABLED=true` habilita el bloqueo persistente de nueva ingesta
mediante `POST /api/admin/tenant-block?tenant_id=<tenant>` y su reactivación explícita
mediante `POST /api/admin/tenant-reactivate?tenant_id=<tenant>`; ambos exigen `admin` y
se auditan. Aplícalo a **todas** las réplicas antes de bloquear y restringe los
productores que publican directamente en NATS. Cada ingesta espera un permiso de
PostgreSQL y devuelve `503` si este no está disponible; el bloqueo espera a las
publicaciones HTTP en curso mientras sus sesiones PostgreSQL permanezcan conectadas.
Si una sesión se pierde durante una publicación, PostgreSQL libera su advisory lock
y el bloqueo puede completarse antes de que termine esa publicación. La barrera
tampoco comprueba que las demás réplicas tengan la opción habilitada. Cada solicitud
de ingesta mantiene una conexión del pool durante la publicación, por lo que una carga
alta puede saturarlo. El bloqueo no detiene los eventos ya encolados.

**Pendiente:** todavía no hay borrado coordinado y
verificable de sus datos en todos los almacenes. No presentes esta exportación ni la
purga de retención como cumplimiento del derecho al olvido. La limpieza de mensajes
ilegibles en la DLQ, versiones retenidas de objetos y respaldos requiere una política
operativa explícita; no debe eliminar datos de otros tenants.

## Límites por tenant

`TENANT_MAX_PAYLOAD_BYTES=acme=4096,otro=1024` fija el tamaño máximo del campo JSON
`payload` para cada tenant autenticado. Se miden los bytes serializados, incluidos
comillas y escapes; los tenants no listados solo tienen el límite global existente.
Un exceso devuelve `413` antes de publicar en NATS. Aplica la misma configuración a
todas las réplicas; esto es un límite de tamaño, no una cuota de tasa ni de volumen.
