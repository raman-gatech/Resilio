# Verification

Resilio's correctness claims are backed by automated tests against real
PostgreSQL and Redis instances, browser tests, and live failure injection.

## Test commands

```bash
make check                 # format, lint, types, unit tests, frontend build
make backend-integration   # PostgreSQL and Redis integration tests
make frontend-e2e          # Playwright desktop and mobile journeys
make reliability           # process and network failure campaign
make benchmark             # worker scaling and recovery measurements
```

The GitHub Actions workflow runs backend, frontend, integration, container, and
reliability jobs. The longer performance campaign is available through manual
workflow dispatch and uploads its reports as artifacts.

## Coverage

| Guarantee | Primary verification |
|---|---|
| DAG validation and dependency scheduling | Unit, property, API, linear, fan-out, and fan-in tests |
| Durable workflow state and migrations | Fresh install, downgrade/upgrade, and schema-drift tests |
| Concurrent schedulers | `FOR UPDATE SKIP LOCKED` contention tests |
| Redis Streams delivery | Real Redis consumer-group integration tests |
| Transactional outbox | Redis outage, dispatcher restart, and post-publish crash replay |
| Worker capacity and duplicate delivery | Concurrent claim and duplicate-message tests |
| Leases and stale-owner rejection | Expiry-boundary, stale completion, and reassignment races |
| Retries, deadlines, and dead letters | Deterministic backoff, exhaustion, timeout, and late-result tests |
| Cancellation and idempotency | Completion/cancellation and duplicate-submission races |
| Tenant quotas and backpressure | Fairness, quota, priority-aging, and saturation tests |
| Public and internal authentication | Credential isolation and header/query verification tests |
| Live event streaming (`WS /v1/events`) | Ordered durable sequence and WebSocket contract tests |
| Cron, fan-out, and compensation | Unit and real PostgreSQL integration, including `test_saga_failure_isolation.py` |
| Container handler | Mocked subprocess unit tests; not a live Docker-in-Docker validation |
| Metrics, logs, and traces | Metric delta, redaction, schema, and trace-continuity tests |
| Operations console | Vitest component tests and Playwright user journeys |
| Crash recovery | Live scheduler, dispatcher, worker, Redis, and network fault scenarios |
| Performance | Checked-in 1/2/4/8/16-worker reports and raw timing samples |

## Required concurrency outcomes

- Two workers receiving duplicate deliveries produce one authoritative claim.
- A completion at lease expiry succeeds only for a current, unexpired token.
- Concurrent parent completions decrement each dependency edge once.
- Concurrent schedulers produce one queue transition and one outbox event.
- Cancellation and completion resolve according to PostgreSQL commit order.
- A dispatcher crash after publication may replay delivery without duplicating
  execution.
- A reassigned task rejects writes from the previous worker's fencing token.
- Concurrent identical idempotent submissions create one workflow run.

The December 31 local audit passed 92 backend unit/property tests, 77 integration
tests against isolated Docker PostgreSQL/Redis, seven frontend component tests,
and six desktop/mobile browser cases. Ruff, strict mypy, frontend lint/types/build,
Alembic schema drift, and Compose configuration checks passed.

The separate historical campaign passed seven live process/network failure
scenarios. That campaign and the performance matrix were not rerun by this audit.
Browser cases stub the API and verify UI behavior; they are not full-stack browser
tests. Exact commands, evidence, and remaining checks are in
[`RESILIO_AUDIT_REPORT.md`](../RESILIO_AUDIT_REPORT.md). Benchmark methodology and
machine-specific results are in [`performance.md`](performance.md).
