# Runbook: respuesta a incidentes y guardia

Este procedimiento es una plantilla operativa para el equipo `platform`, propietario
inicial de las alertas de analytics. Antes de producción, asigna personas y equipos
reales, canales privados, responsables de las dependencias, rotación y escalados en el
sistema de guardia. No incluyas teléfonos, tokens ni datos de clientes en este archivo.

## Severidad y objetivos iniciales

Los tiempos son **objetivos propuestos**, no compromisos medidos. Se cuentan desde la
recepción de la alerta por el proveedor de guardia; no incluyen la duración `for` de
Prometheus ni `group_wait` de Alertmanager. El responsable del servicio debe aprobarlos.

| Nivel | Impacto orientativo | Ejemplos | Reconocimiento | Escalado sin respuesta |
|---|---|---|---|---|
| SEV1 | Pérdida de datos confirmada o indisponibilidad extensa | Eventos aceptados ausentes tras el drenaje, ingesta caída | 5 min | Guardia secundaria a los 5 min; responsable de plataforma a los 10 min |
| SEV2 | Riesgo grave o degradación significativa | `AnalyticsEventLossSuspected`, fast burn, circuit breaker abierto | 10 min | Guardia secundaria a los 10 min; responsable de plataforma a los 20 min |
| SEV3 | Degradación limitada o riesgo creciente | Backlog NATS/DLQ, latencia o slow burn | 30 min en horario de cobertura | Guardia secundaria o responsable de servicio a los 60 min |
| SEV4 | Aviso sin impacto actual | Mantenimiento o anomalía menor | Siguiente jornada | Responsable de servicio según prioridad |

`severity=critical` va a `platform-pager` y exige evaluación inmediata para decidir
SEV1 o SEV2. `severity=warning` va a `platform-default` y comienza en SEV3 salvo que
el impacto justifique elevarlo. Una alerta sin severidad conocida usa el receptor
por defecto: revisa y corrige su clasificación, no supongas que es inocua.

## Roles, rotación y escalado

- **Guardia primaria (`platform`)**: reconoce la alerta, inicia triaje y designa un
  responsable del incidente.
- **Guardia secundaria**: releva a primaria si no confirma a tiempo o necesita apoyo.
- **Responsable del incidente (IC)**: fija severidad, coordina mitigaciones y escalados,
  lleva la cronología y autoriza el cierre. En incidentes pequeños puede ser primaria.
- **Responsable de comunicaciones**: informa a interesados en el canal designado sin
  exponer datos sensibles. En SEV1/SEV2 asigna esta función a otra persona si es posible.
- **Especialista de dependencia**: DBA, mensajería, red o proveedor gestionado según
  el diagnóstico; se incorpora por solicitud del IC.

Configura en el proveedor de guardia cobertura 24x7 para `critical`, turnos y zona
horaria, calendario de vacaciones, secundaria y escalado automático conforme a la
tabla. Define cobertura y horario de `warning` con el responsable del servicio.
Al inicio de cada turno, verifica el calendario y entrega incidentes abiertos,
cambios recientes, silencios y riesgos. Si el proveedor no responde, utiliza el canal
alternativo acordado y escala manualmente; Alertmanager por sí solo no garantiza
acknowledgement ni rotación.

## Triaje inicial

1. Reconoce la alerta en el proveedor; registra hora UTC, alerta, entorno, clúster,
   instancia, responsable y enlace al incidente. Abre un canal privado si corresponde.
2. Evalúa impacto y alcance por servicio/tenant sin copiar cargas ni datos personales.
   Comprueba `/ready`, tasa de errores/latencia, backlog JetStream, DLQ, circuit breaker
   y estado de PostgreSQL, Redis y exportación. Correlaciona logs con `X-Request-ID`.
3. Compara con despliegues, migraciones y cambios recientes. Una réplica sin scrape
   no implica por sí sola que todo el servicio esté caído.
4. Asigna SEV y consulta el runbook de la anotación: [servicio](./service-overview.md),
   [PostgreSQL](./database.md), [NATS](./nats.md), [DLQ](./dlq.md),
   [exportación](./export.md) o [SLO](../slo.md). Escala al especialista si no hay
   mitigación segura o el impacto crece.
5. Prioriza restaurar servicio y preservar datos. No borres streams, mensajes ni
   backups para reducir ruido. Para DLQ usa `dry_run` y el procedimiento específico.
   Documenta cada decisión, responsable y hora; revierte cambios riesgosos cuando
   exista un procedimiento de rollback verificado.
6. Confirma la recuperación: tráfico y `/ready`, drenaje de backlog, estado de DLQ y
   verificación de eventos aceptados contra PostgreSQL. Revisa alertas resueltas.
   Silencia solo alertas identificadas, con motivo, propietario y expiración; un
   silencio no sustituye la resolución.

## Comunicación y cierre

El IC comunica al inicio alcance conocido, impacto, mitigación y próxima actualización;
para SEV1/SEV2 propone actualizar cada 30 minutos, aunque no haya novedades. No
prometas un tiempo de recuperación sin evidencia. En el cierre comunica hora UTC,
impacto conocido, validación de recuperación y seguimiento pendiente. El responsable
de comunicaciones gestiona las comunicaciones externas según la política de la
organización; no compartas credenciales, payloads, PII ni identificadores de clientes
en canales generales.

Después de un SEV1/SEV2, programa un postmortem sin culpabilización, idealmente en dos
días laborables. El responsable de servicio asigna propietario y fecha a cada acción,
hace seguimiento hasta su cierre y revisa cambios en alertas, runbooks y objetivos.

## Plantilla de postmortem

```text
Incidente / enlaces:
Severidad y responsable:
Inicio, detección, reconocimiento, mitigación y cierre (UTC):
Impacto: servicios, duración, alcance por tenant, pérdida o incertidumbre:
Detección: alerta, umbrales, canales y demoras:
Cronología: hora, observación, decisión, responsable y resultado:
Causa técnica y factores contribuyentes:
Qué funcionó / qué dificultó la respuesta:
Verificación de recuperación y datos:
Comunicación a interesados:
Acciones: descripción | responsable | fecha objetivo | seguimiento:
```
