# Política de seguridad

## Reportar una vulnerabilidad

No abras issues públicos para vulnerabilidades. Usa **Security → Report a vulnerability**
(GitHub Private Vulnerability Reporting) en este repositorio. Incluye versión/commit afectado,
pasos de reproducción e impacto. Se acusará recibo en un plazo razonable y se coordinará la
divulgación una vez publicada la corrección.

## Versiones soportadas

Solo la rama `main` y la última etiqueta `v*.*.*` reciben correcciones.

## Identidad administrativa y auditoría

- La DLQ es **global**, no está aislada por tenant y sus mensajes pueden contener datos sensibles.
  Configura `OIDC_ISSUER` y `OIDC_AUDIENCE` para habilitar sus rutas; el descubrimiento
  debe funcionar al arrancar y el emisor debe usar HTTPS en producción. Sin OIDC ni clave
  heredada habilitada, las rutas responden `503`.
- El proveedor de identidad debe emitir JWT **de acceso** con audiencia exclusiva para esta API,
  `sub` y un claim superior `roles` como array de strings. `viewer` lee, `operator` lee y hace
  re-drive, `admin` tiene ambos permisos. Estos roles son de plataforma, no de tenant. Se validan
  firma asimétrica, issuer, audiencia, expiración y `nbf` (con la tolerancia de la biblioteca).
  No se comprueba un claim `typ` de token específico de proveedor: configura el IdP para que
  no emita ID tokens ni otros JWT con esa audiencia y roles administrativos.
- `ADMIN_API_KEY_ENABLED=true` habilita expresamente la `API_KEY` global como `admin` heredado.
  Está desactivado por defecto y no identifica personas; úsalo solo durante la migración.
  Las claves de tenant mantienen la autenticación de ingesta previa y no conceden roles DLQ.
  La CLI usa `DLQ_TOKEN_FILE` o `DLQ_API_KEY_FILE`; protege estos archivos y evita exponer
  tokens en argumentos, historial o repositorios. No uses HTTP remoto sin TLS.
- Rota las claves JWKS en el IdP con solapamiento y prueba la transición. La aplicación cachea
  claves y no hace introspección ni revocación en tiempo real: un token aceptado puede seguir
  siendo válido hasta su expiración; usa tokens cortos y planifica revocaciones en el IdP y
  las réplicas. Las claves de ingesta pueden solaparse en `TENANT_API_KEYS` para el mismo
  tenant; actualiza secretos, despliega gradualmente y retira después la clave antigua.
  `API_KEY` solo admite un valor por réplica: coordina su rotación o migra a OIDC.
- Cada solicitud que alcanza las rutas DLQ, la exportación o el bloqueo administrativo emite JSON `admin_audit` a stdout, incluso rechazos
  y errores: actor (`sub` o `legacy_api_key`), autenticación, rol, tenant `*`, acción, recurso, request ID,
  estado, resultado y resumen de selección/re-drive. No registra tokens ni cuerpos; el valor
  concreto de `reason` y la lista completa de secuencias no forman parte del registro de
  auditoría. `X-Request-ID` puede ser proporcionado por el cliente y no prueba identidad.
  Configura un colector protegido, retención, control de acceso y alertas de pérdida: stdout
  no garantiza entrega ni inmutabilidad. Rotaciones realizadas en IdP/Vault/ESO deben auditarse
  allí; esta aplicación no administra credenciales.
- La exportación de tenant contiene payloads y requiere rol `admin`. Usa TLS, almacenamiento
  restringido y verifica el manifiesto NDJSON; solo cubre PostgreSQL. El borrado coordinado
  por tenant sigue pendiente y no se garantiza derecho al olvido. El bloqueo opt-in de
  nueva ingesta no elimina mensajes en vuelo ni otras copias; una sesión PostgreSQL
  perdida libera su lock incluso si la publicación HTTP sigue en curso.
- Estos controles solo protegen la API y `dlqctl`, no accesos directos al broker: restringe
  credenciales, permisos y red de NATS para impedir la inspección o modificación no autorizada
  de streams y DLQ. Mantén TLS entre clientes, proxy y servicios según el entorno.

## Controles en el pipeline

- `govulncheck` (Go), `npm audit --audit-level=high` y Trivy (filesystem, secretos e imágenes)
  bloquean CI ante hallazgos alcanzables/HIGH/CRITICAL con corrección disponible.
- SBOM CycloneDX por imagen en CI; las imágenes publicadas en GHCR (`release.yml`) llevan SBOM,
  provenance SLSA de BuildKit y firma keyless de cosign por digest.
- Dependabot actualiza semanalmente módulos Go, npm, GitHub Actions (fijadas por SHA) e imágenes base.

Verificar una imagen publicada:

```bash
cosign verify ghcr.io/arierutemplar/event-driven-microservices-ts@sha256:<digest> \
  --certificate-identity-regexp 'https://github.com/Arierutemplar/event-driven-microservices-ts/.github/workflows/release.yml@refs/tags/v.*' \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com
```
