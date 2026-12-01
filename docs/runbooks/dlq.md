# Runbook: Dead Letter Queue

La DLQ es global y puede incluir información de cualquier tenant. Solicita un token de acceso
OIDC con audiencia de la API administrativa y rol `viewer` para consultar o `operator`/`admin`
para re-drive. Configura `DLQ_API_URL` y `DLQ_TOKEN_FILE` con un archivo protegido. La CLI
llama a la API; HTTPS es obligatorio fuera de localhost/loopback y no sigue redirecciones.
El uso de `DLQ_API_KEY_FILE` requiere `ADMIN_API_KEY_ENABLED=true` en el backend y no
identifica al operador individual. Consulta [seguridad](../../SECURITY.md).

## Triage

1. List the DLQ and group messages by reason.
2. Inspect a representative message.
3. Determine whether the failure is permanent or a transient outage.

## Mitigation

- Fix the data or schema issue.
- Redrive only the corrected reason, with `dry_run=true` first.
- Never redrive `decode_error` messages until the decoder or producer contract is fixed.
- Before applying changes run `dlqctl redrive --reason <reason> --dry-run`; then repeat
  without `--dry-run` and confirm. Inspect partial results and errors before retrying.
- The server limits a redrive to two minutes, the CLI waits 135 seconds per request, and
  intermediaries must allow a sufficiently long response timeout. A disconnect or timeout
  does not prove that no messages were processed; inspect the DLQ and audit records first.
- Search `admin_audit` by request ID and actor in the protected log collector. The record
  identifies selection type and counts, not the complete list of sequences or payloads.
