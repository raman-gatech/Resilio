# Operations console

The console is a responsive operational interface for Resilio. Every displayed
state and metric comes from the API and PostgreSQL; unavailable data is shown as
unavailable.

## Routes and operator journeys

```text
/                         measured overview and recent execution
/workflows                searchable and status-filtered run history
/workflows/{run_id}       DAG, task state, event timeline, cancellation
/workers                  fleet health, capacity, counters, heartbeat
/workers/{worker_id}      assigned tasks and registration metadata
/dead-letter              exhausted-task inspection and immutable replay
/create                   JSON validation, graph preview, create and run
```

The shared shell uses a persistent desktop sidebar and a keyboard-accessible
mobile drawer. Tables scroll inside their own containers on narrow screens;
cards and detail layouts collapse without introducing page-level horizontal
overflow. Reduced-motion preferences disable nonessential animation.

## Workflow inspection

The detail view combines four durable resources: the workflow run, immutable
definition, current task runs, and ordered execution events. React Flow lays out
the definition by dependency level and colors each node from its current task
status. Selecting a node or task row opens a drawer with ownership, lease,
retry, latest error, and complete attempt history. The view subscribes to
`WS /v1/events` for immediate event-driven rehydration and also polls every two
seconds so worker failure, retry, reassignment, and cancellation remain visible
even if WebSockets are blocked.

Event sequence—not client time—is still the authoritative ordering. The UI
renders newest first for operational scanning while retaining sequence metadata.

## Dashboard data provenance

`GET /v1/operations/summary` derives:

- current active workflows, queued tasks, online workers, and terminal failures;
- successful task throughput over the preceding minute;
- p95 latency between the latest committed `TASK_READY` event and queue admission;
- total retry count from persisted attempts;
- twelve five-minute queued/completed/failed activity buckets;
- total durable workflows and tasks.

These are lightweight console projections. Prometheus metrics, traces, and
observability dashboards provide deeper system diagnosis. The console labels
its current rollups as PostgreSQL-measured to keep that boundary explicit.

## Creation and control actions

The builder locally checks document shape, unique task IDs, dependency
references, and cycles before rendering a preview. PostgreSQL-backed API
validation remains authoritative when the definition is created. Operators may
create only or create and immediately run with a tenant UUID, JSON input, and
optional idempotency key.

Cancellation and dead-letter retry use the existing durable command APIs. The
console reports backend conflict and overload messages directly and links every
successful replay or submission to its new run.

## Verification

```bash
make frontend-check
make frontend-e2e
```

Vitest covers components, API serialization, local DAG validation, filtering,
and automated serious accessibility violations. Playwright runs workflow/task,
worker, and responsive create journeys in desktop and mobile Chromium. The CI
frontend job installs Chromium and runs both suites before acceptance.
