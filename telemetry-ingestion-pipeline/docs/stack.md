# GBJ Pipeline: Stack

Companions: [design](design.md), [pitfalls](pitfalls.md), [open questions](open-questions.md).

Pinned for local development on 2026-12-28: Go 1.27.5, Kafka 4.4.0, ClickHouse 26.12.10.4, OpenTelemetry Collector contrib 0.167.0, franz-go 1.22.5. Kubernetes-side versions are not pinned yet.

| Layer | Choice | Why | Alternative considered |
|---|---|---|---|
| Language | Go | Small images, simple concurrency, matches target roles | Kotlin |
| Telemetry format | OpenTelemetry logs over OTLP/gRPC | Standard contract; one record per event | Traces; custom NDJSON |
| Collector | OpenTelemetry Collector, contrib distribution | Needed for the Kafka exporter and `file_storage` | Custom HTTP receiver |
| Queue | Apache Kafka in KRaft mode | Durable replay, consumer groups, partition-based scaling | NATS JetStream |
| Kafka on Kubernetes | Strimzi operator | Brokers and topics declared as resources, which suits GitOps | Hand-written StatefulSet |
| Go Kafka client | franz-go (`kgo`) | Pure Go, explicit control of commits, pause and rebalance | confluent-kafka-go (needs cgo), Sarama |
| Database | ClickHouse | Columnar storage, rollups, TTL | |
| ClickHouse on Kubernetes | Altinity ClickHouse operator | `ClickHouseInstallation` resource; replication is later a config change | Official ClickHouse operator |
| Go ClickHouse client | clickhouse-go v2, native protocol | Batch API and per-query settings | ch-go (faster, lower level) |
| Cluster | kind | Free and reproducible | k3d; EKS or GKE later |
| Infrastructure as code | Terraform | Cluster plus Argo CD bootstrap; a cloud environment can be added | Shell scripts |
| Packaging | Helm | Values per environment | Kustomize |
| Delivery | Argo CD, app of apps | Git is the source of truth | Flux |
| Metrics | Prometheus (kube-prometheus-stack) | Operator CRDs for scrape targets and rules | |
| Dashboards | Grafana with the ClickHouse data source | Pipeline health and analytics in one place | |
| Autoscaling (phase 2) | KEDA, Kafka lag scaler | Scales on the signal that matters | HPA with a custom metrics adapter |
| CI | GitHub Actions | Unit, integration and load smoke tests; image build | |
| Integration tests | testcontainers-go | Real Kafka and ClickHouse for replay tests | Mocks |
| Local development | Docker Compose | Faster loop than kind while writing the ingester | |

## Notes

- The Kafka exporter's logs signal is marked beta upstream, so pin the Collector version and read its changelog before upgrading.
- ClickHouse 26.2 changed insert defaults (`async_insert` and deduplication). Set insert settings explicitly instead of relying on them.
- The Terraform provider for kind is community-maintained. A `null_resource` calling the kind CLI is the fallback.
- A laptop running three brokers, ClickHouse and the monitoring stack needs substantial memory; see [open question Q4](open-questions.md).

## Sources

- [Collector Kafka exporter](https://github.com/open-telemetry/opentelemetry-collector-contrib/blob/main/exporter/kafkaexporter/README.md)
- [ClickHouse: deduplicating inserts on retries](https://clickhouse.com/docs/guides/developer/deduplicating-inserts-on-retries)
