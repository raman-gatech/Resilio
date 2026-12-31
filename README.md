# Resilio

[![CI](https://github.com/raman-gatech/Resilio/actions/workflows/ci.yml/badge.svg)](https://github.com/raman-gatech/Resilio/actions/workflows/ci.yml)
[![Live Showcase](https://img.shields.io/badge/Live_Showcase-GitHub_Pages-2563eb)](https://raman-gatech.github.io/Resilio/)
[![Python 3.12](https://img.shields.io/badge/python-3.12-3776ab)](backend/pyproject.toml)

Resilio is a fault-tolerant distributed workflow orchestration and execution
platform. It accepts versioned DAG workflow definitions, persists all
authoritative state in PostgreSQL, dispatches work through Redis Streams,
streams live state over WebSockets, and recovers eligible tasks through persisted retries when
workers or control-plane processes fail.

- **Interactive Showcase & Benchmarks:** [raman-gatech.github.io/Resilio](https://raman-gatech.github.io/Resilio/)
- **Deployment Stacks:** Docker Compose ([`compose.yaml`](compose.yaml)), Kubernetes Helm ([`deploy/helm/resilio`](deploy/helm/resilio)), AWS EC2/ECS Terraform ([`deploy/aws`](deploy/aws))

## Follow one task

The scheduler commits `QUEUED` state and an outbox row together in PostgreSQL.
The dispatcher publishes the outbox event to Redis Streams. A worker must then
claim the task in PostgreSQL before invoking its handler. Redis delivers work;
PostgreSQL decides current ownership. If publication repeats after a crash,
state and lease checks reject duplicate claims and stale results.

See the [core walkthrough and failure limits](docs/interview-guide.md) before
the optional workflow and deployment features.

## Measured Performance & Reliability

The results below are historical local Docker measurements, not a current
capacity guarantee. The baseline and optimized campaigns each measured 6,000
independent `noop` tasks across five worker counts; their two-worker subsets
each contain 1,200 tasks. The final instrumented campaign is a separate run.
The comparison bundles batching, lock-order, quota-counting, and event-allocation
changes; it does not isolate one optimization. See [`docs/performance.md`](docs/performance.md).

| Metric | Measured Result | Source |
|---|---|---|
| **Combined scheduler changes (2 workers)** | **+50.95% throughput** (`81.1 → 122.4 tasks/s`) | [`docs/performance.md`](docs/performance.md) |
| **Scheduling p95 reduction (2 workers)** | **−90.02%** (`4,605.3 ms → 459.7 ms`) | [`docs/performance.md`](docs/performance.md) |
| **Worker `SIGKILL` recovery** | **`11.97 s`** kill-to-success, **`1.65 s`** expiry-to-reclaim (`ABANDONED → SUCCEEDED`) | [`benchmarks/results/final-20260823.md`](benchmarks/results/final-20260823.md) |
| **Live failure-injection matrix** | **7 / 7 scenarios passed** (scheduler/dispatcher/worker `SIGKILL`, duplicate `XADD`, 750ms Redis latency, Redis outage, DB contention) | [`docs/reliability.md`](docs/reliability.md) |
| **Automated verification** | Unit/property, real PostgreSQL/Redis integration, Vitest, and desktop/mobile Playwright checks | [`docs/verification.md`](docs/verification.md) |

![Resilio throughput across 1 to 16 workers](benchmarks/results/final-20260823-throughput.svg)
![Resilio worker SIGKILL crash recovery timeline](benchmarks/results/final-20260823-recovery.svg)

## Documentation

The system contract is defined in [`docs/architecture.md`](docs/architecture.md),
and automated verification coverage is summarized in
[`docs/verification.md`](docs/verification.md).
The implemented HTTP contracts and examples are in [`docs/api.md`](docs/api.md).
Scheduler transactions and locking rules are in
[`docs/scheduler.md`](docs/scheduler.md).
Redis delivery, worker claims, capacity, and failure handling are in
[`docs/workers.md`](docs/workers.md).
Crash-safe dispatch and replay semantics are in
[`docs/outbox.md`](docs/outbox.md).
Task leases, heartbeats, stale-owner rejection, and recovery are in
[`docs/leases.md`](docs/leases.md).
Retry classification, backoff, timeouts, and dead-letter behavior are in
[`docs/retries.md`](docs/retries.md).
Cancellation, submission idempotency, fair scheduling, tenant quotas, and
admission backpressure are in [`docs/controls.md`](docs/controls.md).
The operations console, data provenance, routes, and test coverage
are documented in [`docs/console.md`](docs/console.md).
Metrics, dashboards, trace propagation, JSON logs, and the local telemetry
runbook are documented in [`docs/observability.md`](docs/observability.md).
Automated crash, delay, interruption, duplicate-delivery, and contention tests
are documented in [`docs/reliability.md`](docs/reliability.md).
Reproducible scale, saturation, resource, and crash-recovery measurements are
documented in [`docs/performance.md`](docs/performance.md).

## Technology stack

- Python 3.12, FastAPI, SQLAlchemy 2.x, Alembic, Pydantic
- PostgreSQL as the authoritative state store
- Redis Streams as the task-delivery mechanism
- React, TypeScript, React Flow, Recharts, and Tailwind CSS
- Prometheus, Grafana, OpenTelemetry, and structured JSON logging
- pytest, Hypothesis, Docker-backed integration tests, Vitest, and Playwright
- Docker Compose for the reproducible local environment

## Core guarantees

- Durable, versioned workflow definitions and execution history
- Dependency-safe DAG scheduling
- At-least-once delivery with idempotent claims
- Transactional outbox protection against database/queue dual writes
- Time-bounded database ownership through leases and random UUID lease tokens
- Automatic recovery after worker, scheduler, and dispatcher failure
- Persisted retries with exponential backoff, jitter, and dead-letter handling
- Deterministic cancellation, tenant quotas, priorities, and backpressure
- Correlated metrics, traces, and structured logs across durable queue hops

Lease tokens are equality-checked ownership identifiers, not monotonically
increasing fencing counters. Stale owners cannot commit orchestrator state;
external effects require handler-specific idempotency. The core walkthrough and
optional-feature limits are in [`docs/interview-guide.md`](docs/interview-guide.md).
Historical benchmark artifacts remain unchanged; the local audit records current
verification separately in [`RESILIO_AUDIT_REPORT.md`](RESILIO_AUDIT_REPORT.md).

## Local development

Install the local toolchains and run every fast quality gate:

```bash
make bootstrap
make check
```

Start the complete current environment:

```bash
docker compose up --build -d
```

Run the complete live failure-injection campaign:

```bash
make reliability
```

Run the 1/2/4/8/16-worker benchmark and generate raw results plus charts:

```bash
make benchmark
```

The operations console is available at <http://localhost:3000>, the API at
<http://localhost:8000>, Prometheus at <http://localhost:9090>, Grafana at
<http://localhost:3001>, Jaeger at <http://localhost:16686>, and dependency
readiness at <http://localhost:8000/ready>.
