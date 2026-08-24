# Resilio

Resilio is a fault-tolerant distributed workflow orchestration and execution
platform. It accepts versioned DAG workflow definitions, persists all
authoritative state in PostgreSQL, dispatches work through Redis Streams, and
recovers tasks when workers or control-plane processes fail.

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
Task leases, heartbeats, fencing, and recovery are in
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
- pytest, Hypothesis, Testcontainers, Vitest, and Playwright
- Docker Compose for the reproducible local environment

## Core guarantees

- Durable, versioned workflow definitions and execution history
- Dependency-safe DAG scheduling
- At-least-once delivery with idempotent claims
- Transactional outbox protection against database/queue dual writes
- Time-bounded worker ownership through leases and fencing tokens
- Automatic recovery after worker, scheduler, and dispatcher failure
- Persisted retries with exponential backoff, jitter, and dead-letter handling
- Deterministic cancellation, tenant quotas, priorities, and backpressure
- Correlated metrics, traces, and structured logs across durable queue hops

Performance and reliability claims will only be published when they can be
reproduced using checked-in test and benchmark commands.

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
