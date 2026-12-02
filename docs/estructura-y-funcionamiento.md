# Estructura y funcionamiento del proyecto

Guía de los archivos y carpetas del servicio de analíticas de eventos. El árbol
refleja los archivos fuente y de configuración del repositorio; omite `.git`,
dependencias instaladas (`node_modules`), artefactos generados y cachés.

## 1. Estructura completa

```text
.
├── .github/
│   ├── dependabot.yml
│   └── workflows/
│       ├── ci.yml
│       └── release.yml
├── cmd/
│   ├── api/
│   │   ├── config.go
│   │   ├── config_test.go
│   │   ├── export.go
│   │   ├── logging.go
│   │   └── main.go
│   └── dlqctl/
│       └── main.go
├── docs/
│   ├── estructura-y-funcionamiento.md
│   ├── resilience.md
│   ├── slo.md
│   └── runbooks/
│       ├── backup-restore.md
│       ├── database.md
│       ├── dlq.md
│       ├── export.md
│       ├── nats.md
│       └── service-overview.md
├── frontend/
│   ├── public/
│   │   └── runtime-config.js
│   ├── src/
│   │   ├── components/
│   │   │   ├── ConnectionBadge.test.tsx
│   │   │   ├── ConnectionBadge.tsx
│   │   │   ├── Dashboard.tsx
│   │   │   ├── EventFeed.tsx
│   │   │   ├── EventTypeChart.tsx
│   │   │   ├── HealthIndicator.tsx
│   │   │   ├── IngestPanel.tsx
│   │   │   ├── Sparkline.tsx
│   │   │   └── TrafficSimulator.tsx
│   │   ├── hooks/
│   │   │   ├── useAnalyticsStream.ts
│   │   │   ├── useAnalyticsWebSocket.test.ts
│   │   │   ├── useAnalyticsWebSocket.ts
│   │   │   ├── useEventFeed.ts
│   │   │   ├── useFlash.ts
│   │   │   ├── useIngest.ts
│   │   │   └── useTrafficSimulator.ts
│   │   ├── lib/
│   │   │   ├── format.ts
│   │   │   ├── wsUrl.test.ts
│   │   │   └── wsUrl.ts
│   │   ├── types/
│   │   │   ├── analytics.test.ts
│   │   │   └── analytics.ts
│   │   ├── config.ts
│   │   ├── config.test.ts
│   │   ├── index.css
│   │   ├── main.tsx
│   │   └── test-setup.ts
│   ├── .dockerignore
│   ├── .env
│   ├── Dockerfile
│   ├── index.html
│   ├── nginx.conf
│   ├── package-lock.json
│   ├── package.json
│   ├── tsconfig.json
│   └── vite.config.ts
├── grafana/
│   ├── dashboards/
│   │   ├── analytics-nats-backend.json
│   │   └── analytics-overview.json
│   └── provisioning/
│       ├── dashboards/
│       │   └── dashboards.yml
│       └── datasources/
│           └── prometheus.yml
├── internal/
│   ├── dedup/
│   │   ├── cache.go
│   │   └── cache_test.go
│   ├── distributed/
│   │   ├── store.go
│   │   └── store_test.go
│   ├── domain/
│   │   ├── dlq.go
│   │   ├── event.go
│   │   ├── event_test.go
│   │   ├── export.go
│   │   ├── query.go
│   │   └── repository.go
│   ├── export/
│   │   ├── dir.go
│   │   ├── exporter.go
│   │   ├── exporter_test.go
│   │   ├── lake.go
│   │   ├── parquet.go
│   │   ├── retry.go
│   │   └── s3.go
│   ├── handler/
│   │   ├── analytics_handler.go
│   │   ├── analytics_handler_test.go
│   │   ├── dlq_handler.go
│   │   ├── dlq_handler_test.go
│   │   ├── lake_handler.go
│   │   ├── query_handler.go
│   │   ├── websocket.go
│   │   └── websocket_test.go
│   ├── integration/
│   │   └── integration_test.go
│   ├── middleware/
│   │   ├── adminonly_test.go
│   │   ├── apikey.go
│   │   ├── cors.go
│   │   ├── middleware_test.go
│   │   ├── proxy.go
│   │   ├── proxy_test.go
│   │   ├── ratelimit.go
│   │   ├── redis_ratelimit.go
│   │   ├── redis_ratelimit_test.go
│   │   ├── request_context.go
│   │   ├── tenant.go
│   │   ├── tenant_test.go
│   │   ├── wsauth.go
│   │   ├── wsticket.go
│   │   └── wsticket_test.go
│   ├── observability/
│   │   ├── auth_metrics.go
│   │   ├── dlq_admin_metrics.go
│   │   ├── export_metrics.go
│   │   ├── metrics.go
│   │   ├── metrics_test.go
│   │   ├── nats_metrics.go
│   │   ├── resilience_metrics.go
│   │   ├── tracing.go
│   │   └── tracing_test.go
│   ├── queue/
│   │   ├── consumer.go
│   │   ├── dlq.go
│   │   ├── dlq_admin.go
│   │   ├── dlq_admin_test.go
│   │   ├── dlq_test.go
│   │   ├── nats.go
│   │   ├── resilience_test.go
│   │   └── tracing_test.go
│   ├── repository/
│   │   ├── migrations/
│   │   │   ├── 001_create_events.sql
│   │   │   ├── 002_add_msg_id.sql
│   │   │   ├── 003_unique_event_id.sql
│   │   │   ├── 004_add_tenant_id.sql
│   │   │   └── 005_export_state.sql
│   │   ├── breaker_repository.go
│   │   ├── breaker_repository_test.go
│   │   ├── export_source.go
│   │   ├── export_source_test.go
│   │   ├── memory_repository.go
│   │   ├── memory_repository_test.go
│   │   ├── postgres_repository.go
│   │   └── postgres_repository_test.go
│   ├── resilience/
│   │   ├── breaker.go
│   │   └── breaker_test.go
│   ├── secrets/
│   │   ├── provider.go
│   │   └── provider_test.go
│   ├── transport/
│   │   ├── redis.go
│   │   ├── tls.go
│   │   └── tls_test.go
│   └── usecase/
│       ├── analytics_service.go
│       └── analytics_service_test.go
├── k8s/
│   ├── base/
│   │   ├── backend-deployment.yaml
│   │   ├── backend-service.yaml
│   │   ├── configmap.yaml
│   │   ├── frontend-config.yaml
│   │   ├── frontend-deployment.yaml
│   │   ├── frontend-networkpolicy.yaml
│   │   ├── frontend-pdb.yaml
│   │   ├── frontend-service.yaml
│   │   ├── hpa.yaml
│   │   ├── kustomization.yaml
│   │   ├── namespace.yaml
│   │   ├── networkpolicy-egress.yaml
│   │   ├── networkpolicy.yaml
│   │   └── pdb.yaml
│   ├── eso/
│   │   ├── externalsecret.example.yaml
│   │   ├── kustomization.yaml
│   │   ├── secretstore.example.yaml
│   │   └── serviceaccount.yaml
│   ├── overlays/
│   │   ├── local/
│   │   │   ├── dependencies.yaml
│   │   │   ├── kustomization.yaml
│   │   │   └── secret.local.yaml
│   │   └── production-example/
│   │       └── kustomization.yaml
│   ├── vault-agent/
│   │   ├── deployment-patch.yaml
│   │   ├── kustomization.yaml
│   │   └── serviceaccount.yaml
│   ├── ingress.example.yaml
│   └── README.md
├── scripts/
│   ├── load/
│   │   ├── e2e.js
│   │   └── ingest.js
│   ├── resilience/
│   │   └── outage.ps1
│   └── k6-test.js
├── .dockerignore
├── .env.example
├── .gitignore
├── .golangci.yml
├── alertmanager.example.yml
├── docker-compose.yml
├── Dockerfile
├── go.mod
├── go.sum
├── LICENSE
├── openapi.yaml
├── prometheus-rules.test.yml
├── prometheus-rules.yml
├── prometheus.yml
├── README.md
└── SECURITY.md
```

> `frontend/.env` es un archivo de entorno local presente en el workspace. No se
> deben poner secretos en variables `VITE_*`: se incorporan al bundle del navegador.

## 2. Cómo funciona el servicio

### Camino principal de un evento

1. Un cliente envía `POST /api/events` con un evento JSON.
2. El backend aplica autenticación, identifica el tenant, limita la tasa y valida
   la petición. El tenant se obtiene de la credencial, no del cuerpo recibido.
3. Si NATS JetStream está habilitado, el backend publica el evento y devuelve `202`
   después del ACK de JetStream. Sin NATS se usa un worker pool y una cola en memoria,
   apropiados para desarrollo, no para durabilidad de producción.
4. El consumer procesa mensajes en lotes y persiste en PostgreSQL. Reintenta fallos
   transitorios, usa un circuit breaker cuando la base de datos no está disponible y
   evita duplicados mediante identificadores e índices únicos.
5. Los errores permanentes y los mensajes agotados se envían a la DLQ. El operador
   puede inspeccionarlos y solicitar un re-drive mediante API administrativa o `dlqctl`.
6. El backend actualiza los resúmenes (Redis si está configurado) y los difunde a
   clientes del dashboard por WebSocket.
7. El exportador lee registros de PostgreSQL, genera archivos Parquet y los almacena
   en S3/MinIO con reintentos y estado de progreso. `S3_LIFECYCLE_DAYS` puede caducar
   esos objetos. `schema_version` (por defecto `v1`) se valida antes de aceptarlos.
8. `GET /api/analytics/query` agrega el almacén caliente por tenant, rango, tipo e
   intervalo. `GET /api/analytics/lake` lee esos Parquet (S3/MinIO o `LAKE_DIR`) cuando
   el histórico ya salió de PostgreSQL. El tenant sale de la autenticación.
9. Prometheus recolecta métricas; Grafana presenta dashboards. OpenTelemetry puede
   enviar trazas a un collector OTLP. En Kubernetes, KEDA escala el backend por la
   profundidad de JetStream y por CPU.

### Componentes y responsabilidades

| Componente | Responsabilidad |
|---|---|
| `cmd/api` | Punto de composición: lee configuración, conecta dependencias, registra HTTP, arranca workers/exportador y hace apagado ordenado. |
| `internal/domain` | Tipos del negocio e interfaces de repositorio, DLQ y exportación. |
| `internal/usecase` | Ingesta, procesamiento y cálculo de resúmenes. |
| `internal/handler` | Adaptadores HTTP y WebSocket para eventos, historial, métricas y DLQ. |
| `internal/middleware` | API keys, tenant, CORS, rate limiting, proxies confiables, contexto de request y autenticación de WebSocket. |
| `internal/queue` | Publicación/consumo JetStream, ACK/NACK, reintentos, DLQ y operaciones administrativas. |
| `internal/repository` | Persistencia PostgreSQL o memoria, migraciones, protección con breaker y lectura para exportación. |
| `internal/distributed` y `internal/transport` | Estado y rate limiting compartidos mediante Redis, además de configuración de TLS. |
| `internal/export` | Lectura y generación Parquet, subida a S3 y política de reintentos. |
| `internal/observability` | Métricas Prometheus e instrumentación de trazas. |
| `frontend` | Dashboard React para visualizar datos en vivo, eventos, conectividad, estado de salud e ingesta de prueba. |

## 3. Qué hace cada área y archivo

### Raíz del repositorio

- `README.md`: instalación, configuración, endpoints, operación y limitaciones.
- `openapi.yaml`: contrato OpenAPI de los endpoints HTTP principales.
- `docker-compose.yml`: stack local con backend, frontend, PostgreSQL, Redis,
  NATS, MinIO, Prometheus y Grafana; Alertmanager es opcional.
- `Dockerfile`: compilación multi-stage de los binarios Go `api` y `dlqctl`.
- `.env.example`: ejemplo de variables locales; los valores no son credenciales
  válidas para producción.
- `.dockerignore` y `.gitignore`: archivos excluidos de imágenes y del control de
  versiones, respectivamente.
- `.golangci.yml`: configuración de lint de Go.
- `go.mod` y `go.sum`: dependencias y checksums del backend Go.
- `prometheus.yml`: scrape de `backend:9091/metrics` (listener interno, sin API key) y conexión opcional con Alertmanager.
- `prometheus-rules.yml` y `prometheus-rules.test.yml`: reglas SLO/alertas y sus
  escenarios de prueba.
- `alertmanager.example.yml`: ejemplo de enrutamiento de alertas; requiere configurar
  receptores reales para notificar.
- `SECURITY.md`: reporte de vulnerabilidades y controles de seguridad del proyecto.
- `LICENSE`: licencia del código.

### Backend Go

- `cmd/api/main.go`: composición de dependencias, servidor HTTP, workers y cierre.
- `cmd/api/config.go` y `config_test.go`: carga y validación de configuración.
- `cmd/api/export.go`: configuración e inicio de exportación.
- `cmd/api/logging.go`: configuración de logs estructurados.
- `cmd/dlqctl/main.go`: CLI para consultar y operar la DLQ.
- `internal/domain/event.go`: evento, tenant y resumen de métricas.
- `internal/domain/repository.go`: interfaces para persistencia e historial.
- `internal/domain/dlq.go` y `export.go`: contratos de DLQ y exportación.
- `internal/usecase/analytics_service.go`: lógica de aplicación para almacenar,
  deduplicar y agregar eventos.
- `internal/handler/analytics_handler.go`: endpoints de ingesta, historial, métricas
  y tickets de WebSocket.
- `internal/handler/websocket.go`: conexiones, difusión de resúmenes y cierre.
- `internal/handler/dlq_handler.go`: endpoints HTTP administrativos de la DLQ.
- `internal/middleware/apikey.go`, `tenant.go`, `wsauth.go`, `wsticket.go`:
  autenticación por clave, resolución del tenant y credenciales de WebSocket.
- `internal/middleware/ratelimit.go` y `redis_ratelimit.go`: rate limit local y
  compartido en Redis.
- `internal/middleware/cors.go`, `proxy.go`, `request_context.go`: política CORS,
  cabeceras desde proxies confiables y contexto/ID de request.
- `internal/repository/postgres_repository.go`: acceso a PostgreSQL y operaciones
  de almacenamiento.
- `internal/repository/memory_repository.go`: almacenamiento no persistente para
  modo local y pruebas.
- `internal/repository/breaker_repository.go`: protege llamadas al repositorio con
  circuit breaker.
- `internal/repository/export_source.go`: lectura paginada de datos para exportar.
- `internal/repository/migrations/001_create_events.sql`: crea la tabla de eventos.
- `002_add_msg_id.sql`: agrega el identificador de mensaje del broker.
- `003_unique_event_id.sql`: establece unicidad de eventos; revisar el impacto sobre
  datos existentes antes de migrar una base productiva.
- `004_add_tenant_id.sql`: agrega aislamiento por tenant.
- `005_export_state.sql`: guarda el progreso del exportador.
- `internal/queue/nats.go`: conexión, streams y publicación en JetStream.
- `internal/queue/consumer.go`: consumo por lotes, persistencia, ACK y reintentos.
- `internal/queue/dlq.go` y `dlq_admin.go`: traslado a DLQ y operaciones de consulta
  y re-drive.
- `internal/queue/*_test.go`: cobertura de DLQ, resiliencia y propagación de trazas
  del flujo de mensajería.
- `internal/resilience/breaker.go`: configuración y estado del circuit breaker.
- `internal/dedup/cache.go`: caché temporal para identificar duplicados.
- `internal/distributed/store.go`: resumen agregado compartido y contadores usando
  Redis.
- `internal/transport/redis.go` y `tls.go`: clientes/configuración de transporte.
- `internal/secrets/provider.go`: carga de secretos desde entorno o archivos `*_FILE`.
- `internal/observability/metrics.go`: métricas HTTP y registro central de métricas.
- `auth_metrics.go`, `dlq_admin_metrics.go`, `export_metrics.go`,
  `nats_metrics.go` y `resilience_metrics.go`: métricas específicas de
  autenticación, administración de DLQ, exportación, NATS y resiliencia.
- `internal/observability/tracing.go`: configuración de trazas OpenTelemetry/OTLP
  y propagación de contexto.
- `internal/export/exporter.go`: coordinación de la exportación y watermark.
- `internal/export/parquet.go`: serialización y lectura de registros Parquet en Go puro.
- `internal/export/lake.go`: consulta de objetos ya exportados por tenant, rango y tipo.
- `internal/export/s3.go`: cliente y operaciones sobre S3-compatible, incluida la lectura.
- `internal/export/retry.go`: política de reintentos de exportación.
- `internal/export/*_test.go`, `internal/repository/*_test.go`,
  `internal/usecase/*_test.go`, `internal/resilience/*_test.go`,
  `internal/dedup/*_test.go`, `internal/distributed/*_test.go`,
  `internal/secrets/*_test.go` y `internal/transport/*_test.go`: pruebas unitarias
  de exportación, persistencia, casos de uso, tolerancia a fallos, cachés,
  secretos y transporte.
- Los archivos `*_test.go` prueban la unidad indicada por su nombre; `internal/integration/integration_test.go`
  contiene pruebas que requieren servicios externos configurados.

### Frontend React

- `frontend/src/main.tsx`: punto de entrada React.
- `frontend/src/config.ts`: combina URLs públicas de runtime con variables `VITE_*`
  de desarrollo/build, conservando el fallback local.
- `frontend/public/runtime-config.js`: objeto de configuración vacío para Vite y
  Docker Compose; Kubernetes lo reemplaza con el ConfigMap montado en runtime.
- `frontend/src/config.test.ts`: comprueba que la configuración runtime prevalezca
  y que los valores predeterminados sigan funcionando.
- `frontend/src/index.css`: estilos globales.
- `components/Dashboard.tsx`: compone la vista principal, incluida la consulta por rango.
- `components/QueryPanel.tsx` y `lib/analyticsQuery.ts`: formulario de rango, tipo e intervalo contra `GET /api/analytics/query`.
- `components/ConnectionBadge.tsx`, `HealthIndicator.tsx` y `Sparkline.tsx`:
  estado de conexión, salud y mini-gráficas.
- `components/EventFeed.tsx` y `EventTypeChart.tsx`: eventos recientes y distribución
  por tipo.
- `components/IngestPanel.tsx` y `TrafficSimulator.tsx`: envío de eventos de prueba
  y simulación de tráfico.
- `hooks/useAnalyticsWebSocket.ts` y `useAnalyticsStream.ts`: conexión y consumo
  del flujo de analíticas en vivo.
- `hooks/useEventFeed.ts`, `useIngest.ts`, `useTrafficSimulator.ts` y `useFlash.ts`:
  estado del feed, ingesta, simulación y avisos temporales.
- `frontend/src/lib/format.ts` y `wsUrl.ts`: formateo y resolución de URL WebSocket.
- `frontend/src/types/analytics.ts`: tipos TypeScript del contrato de datos.
- Los archivos de test en `components/`, `hooks/`, `lib/` y `types/` verifican
  componentes, conexión, utilidades y modelos.
- `frontend/package.json` y `package-lock.json`: scripts y dependencias npm.
- `frontend/tsconfig.json` y `vite.config.ts`: compilación TypeScript, Vite y Vitest.
- `frontend/Dockerfile` y `nginx.conf`: build estático y servidor Nginx.
- `frontend/index.html`: documento HTML raíz.

### Observabilidad, despliegue y operación

- `grafana/dashboards/`: definiciones JSON de dashboards de resumen y backend/NATS.
- `grafana/provisioning/`: aprovisionamiento automático de dashboards y datasource.
- `k8s/base/backend-deployment.yaml` y `backend-service.yaml`: ejecutan y exponen
  el backend dentro del clúster.
- `k8s/base/frontend-deployment.yaml` y `frontend-service.yaml`: sirven el dashboard
  estático con Nginx rootless.
- `k8s/base/frontend-config.yaml`: URLs públicas runtime; no debe contener secretos.
- `k8s/base/frontend-pdb.yaml` y `frontend-networkpolicy.yaml`: disponibilidad y
  acceso de red del frontend.
- `k8s/base/configmap.yaml`: configuración no secreta del servicio.
- `k8s/base/hpa.yaml` y `pdb.yaml`: escalado horizontal y disponibilidad durante
  interrupciones voluntarias.
- `k8s/base/networkpolicy.yaml` y `networkpolicy-egress.yaml`: reglas de tráfico
  de red; deben adaptarse a las redes reales.
- `k8s/base/namespace.yaml` y `kustomization.yaml`: aislamiento y composición
  de recursos de la base Kustomize.
- `k8s/overlays/local/`: configuración de desarrollo con dependencias locales; no
  proporciona persistencia/HA de producción. `dependencies.yaml` crea esas
  dependencias; `secret.local.yaml` contiene valores ficticios para pruebas locales.
- `k8s/overlays/production-example/kustomization.yaml`: plantilla que debe adaptarse
  con digests inmutables de ambas imágenes, host, redes y secretos reales.
- `k8s/eso/` y `k8s/vault-agent/`: ejemplos alternativos de integración con
  External Secrets Operator o Vault Agent; no aprovisionan Vault/ESO por sí mismos.
- `k8s/ingress.example.yaml` y `k8s/README.md`: ejemplo TLS con rutas `/api` y
  `/ws` al backend, `/` al frontend, límite de payload y guía de despliegue.
- `scripts/load/ingest.js`: carga HTTP; mide aceptación y latencia.
- `scripts/load/e2e.js`: verifica que los eventos aceptados aparezcan luego en las
  métricas y el historial persistido.
- `scripts/k6-test.js`: perfil adicional de prueba de carga.
- `scripts/resilience/outage.ps1`: ejercicio de fallos y recuperación de dependencias.
- `docs/slo.md`: SLO, indicadores, alertas y cálculo de pérdida sospechada.
- `docs/resilience.md`: pruebas y consideraciones de resiliencia.
- `docs/runbooks/`: procedimientos operativos para servicio, base de datos, NATS,
  DLQ, exportaciones y backup/restore.
- `.github/workflows/ci.yml`: pruebas, lint, escaneo de seguridad, validación de
  Kubernetes, reglas de Prometheus y builds de imágenes.
- `.github/workflows/release.yml`: publicación y firma cosign por digest de imágenes
  de backend y frontend, con SBOM y provenance.
- `.github/dependabot.yml`: actualizaciones automatizadas de dependencias.

## 4. Pruebas y ejecución local

- Backend: `go test ./...` desde la raíz.
- Frontend: `cd frontend`, luego `npm ci`, `npm test` y `npm run build`.
- Stack local: `docker compose up -d --build`.
- Kustomize base: `kubectl kustomize k8s/base`.
- Las pruebas k6 de carga y resiliencia requieren sus herramientas/servicios
  correspondientes; sus resultados locales no garantizan capacidad de producción.

Consulta el [README principal](../README.md) para los valores de configuración,
requisitos de producción, endpoints y comandos detallados.
