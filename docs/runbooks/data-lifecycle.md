# Runbook: ciclo de vida de datos y escala por cola

## Esquema de eventos

`schema_version` es opcional y vale `v1` cuando el productor no lo envía. El registro
vive en `internal/domain/schema.go`, indexado por `(event_type, schema_version)`.

- `click` / `page_view` / `purchase` en `v1` aceptan payload ausente, `null`, texto o
  array, igual que el contrato histórico. Si el payload es un objeto, `page`, `path` y
  `amount` tienen que ser string, string y número.
- Cualquier otra `schema_version` responde `422` y suma
  `analytics_schema_rejected_total`.
- Un tipo sin registro sigue aceptando JSON en `v1`.

La columna `events.schema_version` persiste el valor. El historial la devuelve.

## Particionado de `events`

PostgreSQL solo permite una UNIQUE si incluye la clave de partición. Por eso
`(tenant_id, event_id)` y `msg_id` no pueden vivir sobre una tabla partida solo por
`created_at`. La migración `009_events_time_partitions.sql` crea `event_identity` y
`event_msg_id`, que conservan esa idempotencia.

Si `events` está vacía al migrar, la tabla pasa a `PARTITION BY RANGE (created_at)`
con una partición por defecto y los meses anterior, actual y dos siguientes.
`ensure_events_month(date)` crea el mes que falte.

Si `events` ya tiene filas, la migración no las mueve. `events_partition_plan` queda
con `deferred-nonempty-events`. Para partirla:

1. Detén la ingesta y el exportador. Confirma que el consumer no tiene ack pendientes.
2. Copia `events` a una tabla nueva con el mismo DDL particionado de la migración,
   incluyendo `PRIMARY KEY (id, created_at)` y los índices no únicos.
3. No recrees `idx_events_tenant_event_id` ni `idx_events_msg_id`: esas restricciones
   ya están en las tablas laterales.
4. Renombra en una transacción corta y conserva la secuencia de `id` para no rebobinar
   el watermark de Parquet.
5. Ejecuta `SELECT ensure_events_month(date_trunc('month', now())::date)` para el mes
   en curso y los dos siguientes.
6. Reanuda el exportador solo después de comprobar que `max(id)` no retrocedió.

## Lifecycle del bucket

`S3_LIFECYCLE_DAYS` aplica la regla `expire-exported-parquet` al bucket al arrancar
el exportador. `0` o vacío no toca la política. Compose local usa 90 días. En
producción déjalo vacío hasta fijar el plazo por escrito: la purga de PostgreSQL no
borra objetos, y esta regla sí. No sustituye un backup ni una retención legal.

## Autoescalado por cola

`k8s/base/hpa.yaml` es un `ScaledObject` de KEDA, no un HPA solo de CPU. El clúster
tiene que tener KEDA instalado y Prometheus en
`http://prometheus.monitoring.svc.cluster.local:9090`, que ya scrapea
`analytics_nats_pending_messages`.

- Umbral: 1000 mensajes pendientes por réplica deseada.
- CPU al 70 % sigue como segundo trigger.
- Mínimo 2, máximo 10. Si Prometheus falla tres veces, KEDA cae a 2 réplicas.
- El overlay local borra el ScaledObject. No dejes también un HPA apuntando al mismo
  Deployment: los dos pelearían por `spec.replicas`.
