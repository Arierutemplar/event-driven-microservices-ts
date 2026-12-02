# Objetivos de nivel de servicio (SLO)

Los SLO cubren el camino crítico: aceptar un evento en `POST /api/events` y que llegue a
PostgreSQL. Son objetivos iniciales; revísalos tras 30 días de datos reales.

| SLO | Objetivo | SLI (métrica) | Ventana |
|---|---|---|---|
| Disponibilidad de ingesta | 99 % de peticiones sin `5xx` | `analytics_http_requests_total{path="/api/events"}` | 30 días |
| Latencia de ingesta | p95 < 200 ms | `analytics_http_request_duration_seconds{path="/api/events",method="POST"}` | 5 min sostenido 10 min |
| Pérdida de eventos | < 0,1 % de los publicados sin explicar | Publicados − consumidos − DLQ − duplicados − Δbacklog | 30 min |

- Los `4xx` (validación, autenticación) y `429` (rate limit) no consumen presupuesto:
  son decisiones correctas del servicio. Los `503` sí (dependencia caída, cola llena).
- Un `202` significa que JetStream confirmó la publicación con la configuración activa.
  Solo con `NATS_STREAM_REPLICAS=3`, un clúster JetStream de tres nodos saludable y
  quorum se pretende tolerar la pérdida de un nodo; el `202` por sí solo no prueba esa
  topología. La llegada a PostgreSQL se mide con el SLO de pérdida y se verifica con
  `scripts/load/e2e.js`.
- Los RPO/RTO de producción no están establecidos hasta medir backup/PITR y failover
  en infraestructura representativa. El simulacro de
  `scripts/resilience/backup-restore.ps1` registra una ventana de RPO observada entre
  probes y un RTO limitado al restore/verificación de PostgreSQL en Compose; no son
  SLOs ni resultados de clúster.
- El presupuesto de error mensual es del 1 %: ~7 h 18 min de indisponibilidad total.

## Reglas en Prometheus

[`prometheus-rules.yml`](../prometheus-rules.yml) contiene reglas de grabación
(`analytics:*`) y alertas. [`prometheus-rules.test.yml`](../prometheus-rules.test.yml)
las prueba con `promtool test rules` (también en CI).

| Alerta | Condición | Severidad |
|---|---|---|
| `AnalyticsAvailabilityFastBurn` | Error > 14,4 % en 1 h **y** en 5 min (2 % del presupuesto en 1 h) | critical |
| `AnalyticsAvailabilitySlowBurn` | Error > 6 % en 6 h **y** en 30 min (5 % del presupuesto en 6 h) | warning |
| `AnalyticsIngestLatencyHigh` | p95 > 200 ms durante 10 min | warning |
| `AnalyticsEventLossSuspected` | Pérdida > 0,1 % durante 15 min con > 100 eventos publicados | critical |
| `AnalyticsDLQPublishFailing` | Fallos al publicar en la DLQ | critical |
| `AnalyticsTargetDown` | Prometheus no puede hacer scrape de una réplica | critical |

Las alertas operativas (`AnalyticsNATSBacklog`, `AnalyticsCircuitBreakerOpen`,
`AnalyticsDLQBacklog`, `AnalyticsExporterStalled`, `AnalyticsHighHTTPErrorRate`)
enlazan a sus runbooks en [`runbooks/`](./runbooks/).

### Cómo se calcula la pérdida

```
sin_explicar = Δpublicados − Δconsumidos − ΔDLQ − Δduplicados_consumer
               − Δpending − Δack_pending
```

- `analytics_nats_published_total` no cuenta duplicados detectados por JetStream.
- Un reenvío fuera de la ventana de deduplicación (2 min) se publica dos veces y se
  descarta en el consumer (`analytics_dedup_dropped_total{stage="consumer"}`).
- Si PostgreSQL cae, el backlog crece y explica la diferencia: no se considera pérdida
  (lo vigila `AnalyticsNATSBacklog`).
- Es un indicador agregado: detecta pérdidas sistemáticas, no un evento concreto. Para
  verificación exacta usa `scripts/load/e2e.js` o compara IDs con PostgreSQL.

## Alertmanager: conectar el notificador

En local, `docker compose --profile alerting up -d` arranca Alertmanager con
[`alertmanager.example.yml`](../alertmanager.example.yml) en <http://localhost:9093>.
Prometheus ya apunta a `alertmanager:9093`. Sin integraciones, las alertas se ven en la
UI pero no se envían.

Las reglas de analytics llevan `team=platform`. El ejemplo agrupa por alerta,
clúster, entorno, equipo y SLO: `critical` se enruta a `platform-pager`; `warning`
y cualquier severidad desconocida, a `platform-default`. Ambos receptores están
vacíos en el archivo de ejemplo. Una caída de una réplica no inhibe otras alertas.
Solo el fast burn inhibe el slow burn de disponibilidad del mismo `slo`, `cluster`,
`environment` y `team`; Alertmanager considera iguales las etiquetas ausentes y vacías.
Nunca compartas una instancia entre clústeres o entornos sin configurar esas etiquetas
externas de forma consistente y única.

En producción:

1. Usa un Alertmanager gestionado o desplegado en HA (≥ 2 réplicas con `--cluster.*`),
   o el del stack de monitorización del clúster (kube-prometheus-stack).
2. Configura en cada Prometheus `global.external_labels.cluster` y
   `global.external_labels.environment` con identificadores estables y únicos. Las
   réplicas HA del mismo Prometheus deben usar etiquetas compatibles para deduplicar;
   no uses el nombre de réplica en la identidad enviada a Alertmanager sin configurar
   su eliminación mediante `alert_relabel_configs`.
3. Copia `alertmanager.example.yml`, habilita PagerDuty u Opsgenie en
   `platform-pager` y Slack u otro receptor supervisado en `platform-default`.
   Referencia webhooks y claves con `*_file`, montados desde un Secret, Vault Agent o
   ESO; restringe lectura, acceso a Alertmanager y salida de red a esos proveedores.
   Configura horarios, acknowledgement, escalado y canal alternativo en el proveedor
   siguiendo [respuesta a incidentes](./runbooks/incident-response.md). Las rutas de
   ejemplo no hacen paging mientras los receptores sigan vacíos.
4. El scrape de `analytics-backend` usa `backend:9091/metrics` (`METRICS_ADDR`). Ese listener no exige `API_KEY`. En Kubernetes el puerto `9091` solo se abre hacia el namespace `monitoring`.
5. Con Prometheus Operator, carga las reglas como `PrometheusRule` y la configuración
   como `AlertmanagerConfig`; sin él, ajusta `alerting.alertmanagers` en
   `prometheus.yml` al Service real.
6. Valida la copia con `amtool check-config` y `amtool config routes test`. Prueba el
   circuito completo en un entorno autorizado con una alerta sintética:

   ```bash
   amtool alert add AnalyticsSyntheticTest severity=critical team=platform slo=test \
     cluster=CLUSTER_DE_PRUEBA environment=staging \
     --annotation=summary="Prueba de guardia" --alertmanager.url=http://alertmanager:9093
   ```

   Coordina la prueba previamente con la guardia. Comprueba recepción, reconocimiento,
   escalado, resolución y ausencia de filtraciones en los mensajes. Prueba también
   `warning` y que una alerta de otro clúster no quede inhibida. La validación local
   de reglas y rutas no prueba la entrega ni los servicios externos.
6. Añade una alerta *dead man's switch* (`vector(1)`) hacia un servicio externo
   para detectar que Prometheus o Alertmanager han dejado de funcionar.

El diseño no se considera cerrado hasta que el canal de guardia haya recibido una
alerta real de prueba.
