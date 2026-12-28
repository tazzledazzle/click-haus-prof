# GBJ Pipeline
Gopher-Basalt-Jetstream - a high-throughput telemetry ingestion pipeline written in Go with ClickHouse

## **1. A high-throughput telemetry ingestion pipeline in Go with ClickHouse.**

You already have a design for the ingestion piece in your Bazel remote cache dashboard plan, so this builds on existing work.

- **Build:** An OpenTelemetry Collector sends to a queue (Kafka or NATS), then a Go ingester that does batching, backpressure and retries, writing to ClickHouse.
- **ClickHouse design:** MergeTree sort keys, a materialized view for pre-aggregation, TTL and retention.
- **Deploy and run:** Helm and Argo CD on Kubernetes, provisioned with Terraform, with Prometheus and Grafana for its own metrics.
- **Prove it:** Load-test it and publish throughput, latency, and a cost-per-million-events model. Document what broke at each rate and how you fixed it.

## **2. Operate it: a multi-tenant layer, a game day and automation.**

This turns project 1 into evidence of the operational side the posting emphasizes.

- **Multi-tenancy:** Per-tenant quotas, rate limits and cardinality limits, plus cost attribution per tenant.
- **Reliability:** SLOs with burn-rate alerts and a runbook for each alert.
- **Incident practice:** Run a game day. Kill a consumer, fill a disk, flood one tenant. Write the postmortem with timeline, root cause and fixes.
- **Toil elimination:** Automate one recurring operation found during the game day, such as autoscaling on queue lag or retention management.