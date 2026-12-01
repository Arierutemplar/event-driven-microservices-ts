# Production HA reference (template only)

This is a provider-neutral reference for a production topology. It is intentionally
separate from `overlays/local/` and contains no deployable stateful database manifests:
the repository does not select a PostgreSQL, NATS, Redis, or S3 operator/provider, and
inventing an operator-specific manifest would imply support that has not been tested.
Provision these dependencies using a managed service or an operator already approved
by your platform team. The application overlay must point to their stable private
endpoints and use Secrets/ESO/Vault for credentials.

| Dependency | Production reference | Required checks before cutover |
|---|---|---|
| PostgreSQL | Managed primary with synchronous standby/failover across availability zones; continuous WAL archiving and PITR backups in a separate failure domain. | TLS certificate verification (`POSTGRES_SSLMODE=verify-full`), tested promotion, connection limits, restore from a selected PITR timestamp, and measured RPO/RTO. |
| NATS JetStream | Three JetStream-enabled server nodes across failure domains, each with persistent file storage, cluster routes, monitoring, and client TLS/authentication. Configure `EVENTS` and `EVENTS_DLQ` with `replicas: 3`; the application also sets durable consumer state to three replicas. | Verify cluster quorum and stream/consumer replica health. A single node or a `replicas: 1` stream cannot survive loss of its storage node. |
| Redis | Managed Redis with automatic failover and a stable primary endpoint, persistence appropriate to the provider, TLS, and authentication. | Exercise failover and verify the configured endpoint reconnects. The app expects a Redis URL; do not assume Sentinel discovery is supported by this client. Redis data is derived and is not the event source of truth. |
| Object storage | Durable S3-compatible service in a separate failure domain; enable encryption, versioning/retention policy, and least-privilege bucket access. | Restore/read representative Parquet objects; check lifecycle, retention, access logging, TLS, and the export watermark in PostgreSQL. |

## Application configuration

Set `NATS_STREAM_REPLICAS=3` and `NATS_URL` to a TLS endpoint that can reach all
cluster nodes through NATS server discovery, or to a provider-supported endpoint that
preserves the NATS protocol. The
application refuses production startup if `NATS_STREAM_REPLICAS` is not exactly `3`.
NATS must be a three-node JetStream cluster; the environment variable alone does not
create a cluster or guarantee quorum. A `202 Accepted` follows a successful JetStream
publish acknowledgement. With a three-replica stream and a healthy quorum, that
acknowledgement is replicated; with a single replica, it is not protected against
loss of that server.

The same replica setting is applied to both streams and the durable consumer state.
The deployment still needs persistent storage, anti-affinity across failure domains,
appropriate resource limits, backups for cluster-wide loss, and alerting for quorum,
under-replicated streams, disk pressure, and consumer lag.

Keep PostgreSQL, NATS credentials, Redis credentials, and S3 credentials in a Secret
provider. The frontend receives only public runtime URLs. Use the existing
`overlays/production-example/` as the application overlay template and configure its
egress policy for the real datastore endpoints.

## Recovery validation

Run `scripts/resilience/backup-restore.ps1` only against disposable staging. It
publishes a probe before the database dump, another after it, restores into a unique
temporary database, verifies both probes and migration counts, and writes measured
results to a JSON report. Its RPO is the observed time between the recovered and
missing probes; its RTO covers PostgreSQL restore and verification only. It does not
measure managed failover, the full service recovery, or a production cluster.

Use the procedures in `docs/runbooks/backup-restore.md` for PostgreSQL PITR, NATS
stream backup/restore, Redis failover, and S3 verification. Record each drill's
environment, backup age, measured RPO/RTO, data checks, and any limitations. A
three-node NATS leader-loss drill was executed in isolated Docker Compose (see
`docs/resilience.md`); it does not validate production failover or PITR.
