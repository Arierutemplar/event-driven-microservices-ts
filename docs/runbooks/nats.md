# Runbook: NATS backlog

## Triage

1. Check `analytics_nats_pending_messages` and ack-pending messages.
2. Verify PostgreSQL health and circuit-breaker state.
3. Check consumer errors and pod replica status.

## Mitigation

- Restore the database and allow the consumer to drain.
- Scale consumer replicas only if the durable consumer configuration supports it.
- Do not delete pending stream messages.

## HA verification and node loss

Production requires three JetStream server nodes across failure domains. The backend
sets stream and durable-consumer replication to three when
`NATS_STREAM_REPLICAS=3`; that setting does not provision the cluster. Confirm the
cluster is healthy and inspect both stream configurations before a drill:

```bash
nats server report jetstream
nats stream info EVENTS
nats stream info EVENTS_DLQ
nats consumer info EVENTS analytics-batch-writer
```

Verify the reported replica count is three and that replicas are current before
stopping one node. During the drill, a healthy quorum should continue acknowledging
publishes. If quorum is unavailable, the service must not return success for a publish
without a JetStream acknowledgement; clients should retry timeouts with the same event
ID. After bringing the node back, wait for replica catch-up and recheck stream,
consumer, and pending-message status.

Do not perform this drill against the single-node Compose/local topology. A
three-node leader-loss drill was performed in isolated local Docker Compose; see
[`resilience.md`](../resilience.md). No production-cluster drill or production
RPO/RTO is established by that local result.
