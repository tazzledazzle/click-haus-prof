# GBJ Pipeline: Open Questions

Companions: [design](design.md), [stack](stack.md), [pitfalls](pitfalls.md).

## Resolved (2026-12-28)

| Question | Decision | Effect on the earlier HTTP and spool design |
|---|---|---|
| Ingest path | Kafka replaces the disk spool | Spool, checkpoint, spool shedding levels and StatefulSet are removed |
| Scope | Both README parts, phased | `tenant` added to the contract, sort keys and rollups |
| Deploy target | kind now, cloud optional | Terraform creates the cluster and bootstraps Argo CD |
| Wire format | OTLP logs | NDJSON endpoint and `batch_id` retry scheme are removed |

## Open

Each has a default that the design assumes until you change it.

### Blocks implementation

**Q1. How far must exactness reach?** Offset tokens stop duplicates created by the ingester. They cannot stop a retry before Kafka, which creates a second record. The earlier design covered this with a client `batch_id`; Collector batching removes that boundary.
Default: claim exactness from Kafka to ClickHouse only, and measure the upstream duplicate rate. Alternative: deduplicate by event ID in the ingester, which needs state that survives rebalances.

**Q2. Which flush-boundary strategy?** See [design, flush boundaries](design.md). Default: save the intended range in the commit metadata.

**Q3. What is the hit rate?** The earlier query divided hits by all events, including executions and errors. If a miss is followed by an execution event, one action counts twice.
Default: `hit / (hit + miss)` over `GetActionResult` only.

**Q4. What machine runs the benchmarks?** CPU, memory and free disk decide the broker count and whether 50,000 events/s is a sensible target.
Default: 3 small brokers if memory allows, otherwise 1 with the limitation stated.

### Needed before the phase it affects

**Q5. Where does invocation-level data come from?** The `invocations` table (mode, durations, byte totals, BEP fields) has no source in the event contract.
Default: defer the table.

**Q6. What is a tenant?** A team, an organization, or a Bazel instance name? Is it trusted input or derived from authentication?
Default: a separate `tenant.id`, trusted in phase 1, with 5 to 10 synthetic tenants.

**Q7. What happens to a tenant over quota?** Reject at the edge, shed detail rows only, or lower its sampling rate?
Default: shed detail rows and keep counters.

**Q8. Does a per-target view matter?** The earlier notes mention `target`, but the event has no such field, and sampling hits would prevent exact per-target hit analysis.
Default: leave `target` out.

**Q9. Which SLO numbers?** 99.9% completeness and 60 s freshness are placeholders.
Default: keep them and revisit after the first load test.

**Q10. Which toil gets automated?** The README says it should come from the game day.
Default: expect lag-based autoscaling and confirm afterwards.

### Naming and presentation

**Q11. What does "Gopher-Basalt-Jetstream" refer to?** "Jetstream" usually means NATS JetStream, and this design uses Kafka. Keep the name, or rename it?
Default: keep GBJ as a codename.

**Q12. What is the repository name?** The folder is `click-haus-prof/telemetry-ingestion-pipeline`; the earlier Argo CD example points to `telemetry-pipeline`.
Default: decide before writing the Argo CD manifests.

**Q13. Is there a deadline or time budget?** It determines whether phase 2 and a cloud run are realistic.
Default: no deadline; phase order as written.
