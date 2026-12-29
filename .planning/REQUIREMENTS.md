# Requirements: GBJ Pipeline — "Prove it"

**Defined:** 2026-12-29
**Core Value:** Publish load-test numbers that can be trusted: how fast the pipeline goes, where it breaks, and what fixed it.

## v1 Requirements

### Baseline

- [ ] **BASE-01**: The pipeline deploys to local kind from committed code and carries events from generator to ClickHouse
- [ ] **BASE-02**: One command runs a load test and records its settings, commit and results
- [ ] **BASE-03**: Rebuilt code gets a unique image tag, so the next deploy runs it
- [ ] **BASE-04**: Unit tests run automatically on every push

### Correctness

- [ ] **CORR-01**: A partition retrying past the deduplication window does not inflate `action_counters`
- [ ] **CORR-02**: Events lost to Kafka retention or a full Collector queue are counted in metrics and alerted on
- [ ] **CORR-03**: An event with an out-of-range timestamp is rejected alone, without dead-lettering the rest of its batch, and gets the same decision on replay
- [ ] **CORR-04**: Repeated load runs do not reuse request or invocation IDs unless a seed is given on purpose

### Measurement

- [ ] **MEAS-01**: The load test steps up the event rate until the pipeline stops keeping up
- [ ] **MEAS-02**: Each run reconciles events sent against events stored in ClickHouse and reports the difference by cause
- [ ] **MEAS-03**: Each run records throughput, end-to-end latency, consumer lag, CPU, memory and disk use
- [ ] **MEAS-04**: The generator emits execute, queue time, error and invalid events in a stated mix, as well as cache hits and misses

### Publish

- [ ] **PUB-01**: A results report states maximum sustained throughput, latency and the machine specs
- [ ] **PUB-02**: A cost model gives cost per million events from measured resource use and cited list prices
- [ ] **PUB-03**: A log records each limit hit, its cause, the fix and the re-measured result
- [ ] **PUB-04**: A Grafana dashboard shows a load run's rate, latency, lag, loss and resource use

## v2 Requirements

- **CLOUD-01**: Reproduce the results on real cloud infrastructure with billed costs
- **OPS-01**: Per-tenant quotas, rate limits and cardinality limits
- **OPS-02**: Cost attribution per tenant
- **OPS-03**: Game day with a written postmortem
- **OPS-04**: Autoscaling or retention automation based on game day findings

## Out of Scope

| Feature | Reason |
|---------|--------|
| `terraform/envs/cloud/` | Results come from local kind and cost is modeled |
| Multi-tenancy, game day, autoscaling | Belongs to the later "Operate it" project |
| Fixes that do not affect the measured numbers | Two-week deadline |

## Traceability

| Requirement | Phase | Status |
|-------------|-------|--------|

**Coverage:**
- v1 requirements: 16 total
- Mapped to phases: 0
- Unmapped: 16

---
*Requirements defined: 2026-12-29*
