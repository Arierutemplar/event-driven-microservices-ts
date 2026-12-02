# Kubernetes deployment notes

The base deploys the backend and static frontend, but remains a template rather than
an independently deployable production environment. Create an overlay with the real
immutable image digests, PostgreSQL host/user/database, HTTPS origins and the
**actual ingress-controller source CIDRs** in
`TRUSTED_PROXY_CIDRS`. Do not trust all pod or internet networks. Restrict backend
ingress at the network layer to the ingress controller and monitoring components,
and ensure the ingress overwrites forwarding headers and terminates TLS.

The namespace enforces Pod Security `restricted`; the backend runs as UID 10001 and
the frontend as UID 101, both with a read-only root filesystem, no capabilities and
seccomp `RuntimeDefault`. `overlays/local` relaxes enforcement to `baseline` only
because its bundled PostgreSQL/Redis/NATS images run as root. Tagging `v*.*.*` runs
`.github/workflows/release.yml`, which publishes and signs the backend and
`ghcr.io/arierutemplar/analytics-dashboard` frontend images with cosign. The release
summary prints both immutable digests. The manifests ship
`REPLACE_WITH_RELEASE_SHA256_DIGEST` on purpose. That token is not an image digest.
`.github/workflows/release.yml` job `deploy-guard` fails while it, or a zero digest,
is still under `k8s/`. Replace it with `digest: sha256:<64 hex>` from that job
before applying `overlays/production-example`.

## Escala por profundidad de cola

`base/hpa.yaml` es un ScaledObject de KEDA. Escala `analytics-backend` por
`max(analytics_nats_pending_messages)` (1000 mensajes por réplica deseada) y, además,
por CPU al 70 %. Hace falta KEDA y un Prometheus en el namespace `monitoring` que
scrapee el puerto 9091. El overlay local elimina ese objeto. No añadas un segundo HPA
sobre el mismo Deployment. El procedimiento está en `docs/runbooks/data-lifecycle.md`.

## Frontend y configuración runtime

`base/` contiene `analytics-frontend` (Deployment/Service), su PDB y su NetworkPolicy.
El ConfigMap `analytics-frontend-config` monta `runtime-config.js` como archivo
estático. Solo contiene URLs públicas; no añadas API keys, tokens ni credenciales.
El overlay de producción sirve API y WebSocket desde el mismo host HTTPS. Para acceder
al dashboard con autenticación, integra un BFF/sesión que autorice las llamadas y
solicitudes de ticket; el repositorio no incluye ese BFF y no debe resolverlo
incrustando secretos en el navegador.

Para una prueba local con port-forward, construye e importa ambas imágenes `:local`,
aplica `overlays/local`, y expón ambos servicios:

```powershell
docker build -t event-driven-microservices-ts:local .
docker build -t analytics-dashboard:local ./frontend
# kind load docker-image event-driven-microservices-ts:local analytics-dashboard:local
kubectl apply -k k8s/overlays/local
kubectl -n analytics port-forward svc/analytics-backend 8080:8080
kubectl -n analytics port-forward svc/analytics-frontend 8081:8080
```

El ConfigMap local apunta la UI al backend en `localhost:8080`; CORS y WebSocket
permiten `localhost:8081` y Vite en `localhost:5173`. Las credenciales y servicios
locales son solo para desarrollo. Ejecuta cada `kubectl port-forward` en una terminal
separada; usa el comando equivalente de importación de imágenes para k3d/minikube.
El ConfigMap no publica `API_KEY`: las llamadas autenticadas del dashboard requieren
un BFF/sesión o una configuración de desarrollo aislada, no una clave real en el
bundle del navegador.

## Administrative OIDC access

The base disables legacy DLQ API-key access. In the production overlay set the
non-secret `OIDC_ISSUER` (HTTPS) and `OIDC_AUDIENCE` in `analytics-config`, and
configure the IdP access-token roles as described in `../SECURITY.md`. Without both
OIDC values or explicit `ADMIN_API_KEY_ENABLED=true`, DLQ routes return `503`.
The backend needs DNS and outbound HTTPS access to both OIDC discovery and the
advertised JWKS endpoint at startup/verification time. Adapt egress destinations and
ports for the actual IdP and private CA without opening unrestricted egress.
Collect and protect the `admin_audit` stdout records; the example does not provision
an audit collector or prove a real cluster/IdP deployment.

## Vault Agent or ESO

Choose **one** of the following integrations for a deployment. Both examples assume
Vault KV v2 mounted at `kv`, the secret `analytics/backend`, and five string properties:
`api_key`, `ws_ticket_secret` (at least 32 characters), `postgres_password`, `nats_url`
and `redis_url`. The base ConfigMap sets `WS_AUTH_MODE=ticket`: browsers obtain a
short-lived, tenant-bound ticket from `POST /api/ws-ticket` and no static WebSocket token
is deployed. The legacy `WS_TOKEN` is not used in Kubernetes. Store real
values in Vault outside this repository. Grant each Vault role only `read` on
`kv/data/analytics/backend`; bind it to the indicated Kubernetes service account,
namespace `analytics` and token audience `vault`. Configure Vault's Kubernetes auth
backend and TokenReview permissions according to your cluster and Vault deployment.
The application still requires the non-secret production settings described above.

### Vault Agent injection

`vault-agent/` is a Kustomize overlay using Vault Agent Injector and a projected
service-account token for audience `vault`. It removes the ESO `envFrom` reference,
renders five separate files readable by UID 10001, and supplies their `_FILE` paths to
the application. The agent init container fails on missing template keys; no Vault
token is shared with the application. This example uses init-only injection because
the backend reads secrets once at startup.

Install the Vault Agent Injector, configure its webhook and TLS to Vault, then replace
`vault.example.com`, the Vault role, mount path and any private CA configuration in
the overlay. Bind Vault role `analytics-agent` to service account
`analytics-vault-agent`. With a private Vault CA, configure the injector or mount a
CA using its `tls-secret` and `ca-cert` annotations; never disable TLS verification.
Inspect with `kubectl kustomize k8s/vault-agent` before applying. Coordinate a rolling
restart after rotation; the init-only agent does not refresh files.

### External Secrets Operator

The secret manifests in `eso/` are templates and are excluded from the base.
Install ESO, create namespace `analytics`, then apply `eso/serviceaccount.yaml`,
an adapted `eso/secretstore.example.yaml`, and `eso/externalsecret.example.yaml`. Bind Vault
role `analytics-eso` to service account `analytics-eso-vault`; ensure ESO is allowed
to request that service account's token. Set the real Vault URL and, for a private CA,
configure the SecretStore `caProvider` to reference a trusted CA ConfigMap. ESO creates
the Kubernetes Secret `analytics-secrets`, which the base deployment reads via
`envFrom`; Kubernetes Secret encryption and access controls must be configured by the
cluster operator. Wait for both `SecretStore` and `ExternalSecret` to report Ready
before deploying the backend. ESO refreshes the Kubernetes Secret every hour, but
environment variables do not update in running pods: roll out the deployment after
rotation.

For either option, add optional `TENANT_API_KEYS`, S3 credentials or OTLP headers only
when needed, using the same `_FILE` mechanism for Agent or extra ESO mappings. Never
commit rendered files, access tokens, or the resulting Kubernetes Secret. The examples
require an external Vault and were not applied to a live cluster.

`ingress.example.yaml` is applied separately: Kustomize rejects resources outside
an overlay's root. Set the real ingress class and hostname, create
`analytics-ingress-tls` through your certificate manager, then apply it to the
production namespace, for example:

```bash
kubectl -n analytics-prod apply -f k8s/ingress.example.yaml
```

The example routes `/api` and `/ws` to the backend and `/` to the frontend. Its
2 MiB ingress body cap leaves room for request framing; the API itself enforces its
existing 1 MiB body limit. WebSocket proxy timeouts are extended for long-lived
connections. Security headers on backend routes use an ingress-nginx configuration
snippet; the controller must permit reviewed snippets. If cluster policy forbids
snippets, configure the same response headers through the controller's managed
global policy rather than enabling snippets cluster-wide just for this example.
Protect traffic between the ingress and backend with mTLS at the service mesh or
enable the backend's
`TLS_CERT_FILE`/`TLS_KEY_FILE` and configure HTTPS upstream and probes in an overlay.
Use `verify-full` for PostgreSQL, `tls://` for NATS and `rediss://` for Redis; mount
the corresponding CA and optional client certificates if private PKI is used.

Enable OTLP with a TLS collector endpoint and suitable egress/credentials in an
overlay. Ensure collector availability and sampling are appropriate for the load.
`kubectl kustomize` and CI validate rendering/schema only; they do not provision
external services, ingress, secrets, certificates or prove high availability. The
standalone ingress example is also schema-checked in CI, but must be configured and
tested with the target controller.

## Listo para portafolio vs. Requisitos de infraestructura real en producción

**Listo para portafolio (verificable sin infraestructura externa):** `kubectl kustomize`
renders `base`, `overlays/local`, `overlays/production-example`, `vault-agent` and `eso`;
the CI pipeline tests the backend against real PostgreSQL, Redis and NATS JetStream,
validates Prometheus rules/Alertmanager config and scans the images. The repository is
ready to validate as a deployment package and portfolio implementation. It does not
certify a live environment.

**Requisitos de infraestructura real en producción.** Before production, an
operator must:

- apply both immutable image digests and real namespace/service-account values;
- provision PostgreSQL, NATS, Redis and object storage with HA and backups;
- install and test Vault/ESO or another secret delivery mechanism;
- configure ingress, certificates, private CA bundles, proxy CIDRs and network policies;
- configure Alertmanager or an external alert receiver and test paging/recovery;
- run the k6 profiles and outage/recovery drills against representative infrastructure;
- configure artifact signing/attestation and CVE exception handling if required.

The local and production-example overlays, ingress schema validation, `kubectl kustomize`,
Compose validation and CI integration are evidence of configuration correctness; they do not replace
external infrastructure validation.

The provider-neutral HA topology and its explicit validation limits are documented in
[`production-ha/`](./production-ha/README.md). It is a reference template, not an
operator-specific Kubernetes installation.
