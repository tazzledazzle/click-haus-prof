# GBJ Pipeline (Gopher-Basalt-Jetstream)

## What This Is

A telemetry ingestion pipeline for Bazel remote cache events: an OpenTelemetry Collector sends to Kafka, and a Go ingester batches, retries and writes to ClickHouse. It is a portfolio project meant to show that its author can build a high-throughput pipeline and measure how it behaves under load. The code is in `telemetry-ingestion-pipeline/`.

## Core Value

Publish load-test numbers that can be trusted: how fast the pipeline goes, where it breaks, and what fixed it.

## Requirements

### Validated

<!-- Inferred from the code. Unit tests pass; the deployed stack was not run during mapping. -->

- ✓ Collector to Kafka to ingester to ClickHouse data path — existing
- ✓ Batching, backpressure and retries with deduplication tokens — existing
- ✓ Dead-letter queue and replay tool — existing
- ✓ ClickHouse schema with pre-aggregated counters and TTL — existing
- ✓ Synthetic load generator (cache hit and miss only) — existing
- ✓ Helm charts, Argo CD applications, Terraform for a local kind cluster — existing
- ✓ Ingester metrics, Grafana dashboards, alerts and runbook — existing

### Active

- [ ] The deployed stack on kind matches the code and runs end to end
- [ ] Defects that would skew results (over-counting, silent loss) are fixed or shown not to occur
- [ ] Load can be ramped in a repeatable way, with each run's settings recorded
- [ ] Each run reports throughput, latency and loss, with inserted rows reconciled against events sent
- [ ] The breaking point is found, fixed and re-measured, repeatedly
- [ ] A cost-per-million-events model based on measured resource use and list prices
- [ ] A published write-up: max throughput, latency, cost, and what broke at each rate

### Out of Scope

- Real cloud deployment and `terraform/envs/cloud/` — results come from local kind, and cost is modeled
- Multi-tenant quotas, rate and cardinality limits, cost attribution — belongs to the later "Operate it" project
- Game day and postmortem — needs the measured baseline first
- Autoscaling and toil automation — follows the game day
- Fixes that do not affect the measured numbers — the deadline is two weeks

## Context

- The codebase is mapped in `.planning/codebase/`. `CONCERNS.md` there lists the known risks, most of them read from code and not reproduced.
- Relevant risks: counters can double after a long partition retry; wide timestamp spreads can dead-letter a whole batch; offsets falling behind Kafka retention skips data silently; the Collector sending queue may drop data early in an outage; offset commits and decoding are serialized.
- The generator reports no metrics and emits a narrow mix of events. Reusing a seed makes tables disagree, which would corrupt reconciliation.
- Uncommitted changes to the migration Job, alerts and dashboard are not on `main`, so the Argo CD path would deploy without them.
- Load generator, pipeline and databases share one machine, so results describe that machine. The write-up has to state its specs.

## Constraints

- **Timeline**: Ready within 2 weeks, about 2027-01-12.
- **Environment**: Local kind cluster, no cloud spend. Needs about 8 GB for Docker and 10 GB of free disk.
- **Tech stack**: Go, OpenTelemetry Collector, Kafka, ClickHouse, Helm, Argo CD, Terraform — already built.

## Key Decisions

| Decision | Rationale | Outcome |
|----------|-----------|---------|
| "Prove it" before "Operate it" | A game day needs a measured baseline | — Pending |
| Measure on local kind | No cloud spend and no cloud environment to build | — Pending |
| Done means finding the breaking point, not hitting a preset target | Shows what broke and how it was fixed | — Pending |

## Evolution

This document evolves at phase transitions and milestone boundaries.

**After each phase transition** (via `/gsd-transition`):
1. Requirements invalidated? → Move to Out of Scope with reason
2. Requirements validated? → Move to Validated with phase reference
3. New requirements emerged? → Add to Active
4. Decisions to log? → Add to Key Decisions
5. "What This Is" still accurate? → Update if drifted

**After each milestone** (via `/gsd-complete-milestone`):
1. Full review of all sections
2. Core Value check — still the right priority?
3. Audit Out of Scope — reasons still valid?
4. Update Context with current state

---
*Last updated: 2026-12-29 after initialization*
