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
| Leases and fencing | Expiry-boundary, stale completion, and reassignment races |
| Retries, deadlines, and dead letters | Deterministic backoff, exhaustion, timeout, and late-result tests |
| Cancellation and idempotency | Completion/cancellation and duplicate-submission races |
| Tenant isolation and backpressure | Fairness, quota, priority-aging, and saturation tests |
| Public and internal authentication | Credential isolation and header/query verification tests |
| Live event streaming (`WS /v1/events`) | Ordered durable sequence and WebSocket contract tests |
| Cron schedules, dynamic fan-out, sagas, container handler | Unit and integration tests (`test_cron.py`, `test_workflow_api.py`) |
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

The latest reference run passed 75 backend unit/property tests, 55 integration
tests, seven frontend component tests, six browser journeys, and all seven live
failure scenarios. Exact benchmark methodology and machine-specific results are
documented in [`performance.md`](performance.md).
