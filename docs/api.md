# Resilio API

The public API is versioned under `/v1`. Commands return durable PostgreSQL
state; Redis availability does not define whether a definition or run exists.

## Create a workflow definition

`POST /v1/workflow-definitions` validates the submitted graph and creates a new
immutable version for the workflow name.

```json
{
  "name": "checkout",
  "description": "Durable checkout pipeline",
  "tasks": [
    {
      "id": "validate",
      "handler": "validate_order"
    },
    {
      "id": "inventory",
      "handler": "reserve_inventory",
      "depends_on": ["validate"]
    },
    {
      "id": "payment",
      "handler": "process_payment",
      "depends_on": ["validate"]
    },
    {
      "id": "finalize",
      "handler": "finalize_order",
      "depends_on": ["inventory", "payment"]
    }
  ]
}
```

Successful responses include the assigned version and graph analysis:

```json
{
  "id": "<workflow-definition-uuid>",
  "name": "checkout",
  "version": 1,
  "analysis": {
    "task_count": 4,
    "dependency_count": 4,
    "maximum_parallelism": 2,
    "topological_order": ["validate", "inventory", "payment", "finalize"]
  }
}
```

The full response also returns the persisted description, task configuration,
and creation timestamp. Repeating the name creates version 2; version 1 remains
addressable through `GET /v1/workflow-definitions/{id}`.

`GET /v1/workflow-definitions?limit=100` returns recent definition summaries,
including immutable version and task count, for selection and navigation in the
operations console. The bounded limit accepts values from 1 through 500.

Validation rejects empty workflows, duplicate task IDs, duplicate edges,
unknown dependencies, self-dependencies, and cycles. Graph errors return HTTP
422 with a stable code such as `cyclic_workflow` and structured details.

## Start a workflow run

`POST /v1/workflow-runs` atomically creates the workflow run, every task run,
and its initial events.

```json
{
  "workflow_definition_id": "<workflow-definition-uuid>",
  "tenant_id": "<tenant-uuid>",
  "input": {
    "order_id": "order-123"
  }
}
```

Root tasks begin `READY`. Tasks with unresolved parents begin `BLOCKED`, with
their exact `remaining_dependencies` persisted. The run snapshots its definition
version, so later versions cannot change an existing execution.

Clients may send an `Idempotency-Key` header. Its scope is the submitted
tenant. Repeating the same key and canonical request returns the original run;
reusing it with different input or a different definition returns HTTP 409 with
`idempotency_conflict`. The key and run creation commit atomically.

Admission counts every nonterminal task already in the system plus the task
count of the requested definition. If accepting the request would exceed
`RESILIO_GLOBAL_ACTIVE_TASK_LIMIT`, the API returns HTTP 429 with
`submission_overloaded` and `Retry-After: 1`; no partial workflow is created.

## Cancel a workflow run

```text
POST /v1/workflow-runs/{workflow_run_id}/cancel
```

Cancellation is idempotent while requested or complete. Tasks that have not
started become `CANCELLED` in the request transaction. Running tasks become
`CANCEL_REQUESTED`; their heartbeat causes cooperative handler cancellation and
then closes the task and attempt as `CANCELLED`. An expired cancelled lease is
also finalized without retry. Cancelling a workflow that already succeeded or
failed returns HTTP 409 with `workflow_terminal`.

## Read execution state

```text
GET /v1/workflow-runs?limit=100&status=RUNNING&tenant_id={tenant_id}
GET /v1/workflow-runs/{workflow_run_id}
GET /v1/workflow-runs/{workflow_run_id}/tasks
GET /v1/workflow-runs/{workflow_run_id}/events
GET /v1/workers
```

The run collection is newest-first and adds definition name plus total,
completed, active, and failed task counts. Both filters are optional and the
bounded limit accepts values from 1 through 500.

Events have a unique sequence within their workflow run. Sequence order is the
authoritative timeline order when multiple transitions share a timestamp.

Task snapshots include `attempt_count`, `assigned_worker_id`,
`lease_expires_at`, `next_retry_at`, the latest error, `started_at`, and
`completed_at`. Lease tokens are secret worker credentials and are never
returned from the public API.

Definitions accept an immutable retry policy on each task:

```json
{
  "timeout_seconds": 30,
  "max_attempts": 5,
  "retry_base_seconds": 2,
  "retry_max_seconds": 60,
  "retry_jitter_ratio": 0.2
}
```

Attempt and dead-letter inspection are available through:

```text
GET /v1/task-runs/{task_run_id}/attempts
GET /v1/dead-letter-tasks
POST /v1/dead-letter-tasks/{task_run_id}/retry
```

Attempt history includes the attempt number, worker, outcome, timing,
retryability, output, and error. The dead-letter response identifies exhausted
tasks and their latest error. Operator retry creates a fresh run using the same
immutable definition, tenant, and input; it never reopens the terminal source
run. Both source and replay event histories contain their audit linkage.

`GET /v1/workers` returns each stable worker identity, lifecycle state,
capacity, active-task count, successful/failed execution counters, registration
time, and most recent heartbeat time.

`GET /v1/workers/{worker_id}` adds the worker's currently assigned `RUNNING` or
`CANCEL_REQUESTED` tasks, including workflow linkage, attempt number, and lease
expiry.

## Operations summary

`GET /v1/operations/summary` is a read-only PostgreSQL projection for the web
console. It returns current workflow/task/worker counts, queue depth, retries,
successful tasks per second over the preceding minute, p95 time from the latest
durable `TASK_READY` event to queue admission, and twelve five-minute activity
buckets. These values are measured from authoritative state and are not
Prometheus substitutes; service instrumentation is documented in
[`observability.md`](observability.md).

Workers register or reconnect through `POST /internal/workers/register`. This
internal endpoint upserts the stable identity and rejects capacity reductions
below the number of active tasks.

Administrators configure per-tenant execution isolation through:

```text
PUT /internal/tenant-quotas/{tenant_id}
GET /internal/tenant-quotas/{tenant_id}
```

The request contains positive `max_running_tasks` and `max_queued_tasks` values.
New tenants receive the configured defaults on their first submission. The
scheduler enforces the queued limit; workers enforce the running limit while
counting both `RUNNING` and `CANCEL_REQUESTED` tasks as occupied capacity.

## Live event stream (`WS /v1/events`)

`WS /v1/events` streams durable `ExecutionEvent` records committed to PostgreSQL
in deterministic sequence order. Clients may pass optional query parameters:

- `workflow_run_id`: stream only events belonging to one workflow execution;
- `after_sequence`: resume after a known workflow event sequence;
- `limit`: close cleanly after delivering a bounded number of events;
- `api_key`: authenticate browser WebSocket connections when `RESILIO_AUTH_ENABLED=true`.

Each message is a versioned JSON envelope:

```json
{
  "schema_version": "1.0",
  "type": "execution_event",
  "event": {
    "id": "<event-uuid>",
    "workflow_run_id": "<workflow-run-uuid>",
    "task_run_id": "<task-run-uuid>",
    "sequence": 4,
    "event_type": "TASK_SUCCEEDED",
    "metadata": {
      "task_key": "payment"
    },
    "timestamp": "2026-08-23T12:00:01Z"
  }
}
```

## Authentication

When `RESILIO_AUTH_ENABLED=true`:

- Public `/v1/*` endpoints require a configured tenant key via `X-API-Key: <key>`
  or `Authorization: Bearer <key>` (`RESILIO_PUBLIC_API_KEYS`).
- Internal `/internal/*` endpoints require the separate worker/control token via
  `X-Worker-Token: <token>` or `Authorization: Bearer <token>`
  (`RESILIO_INTERNAL_WORKER_TOKEN`).
- Public tenant keys cannot call `/internal/*` routes, and internal worker
  tokens cannot call `/v1/*` routes.

## Cron schedules, dynamic fan-out, and saga compensation

```text
POST   /v1/workflow-schedules
GET    /v1/workflow-schedules?tenant_id={tenant_id}
DELETE /v1/workflow-schedules/{schedule_id}
```

Workflow schedules persist a 5-field UTC `cron_expression` (e.g. `*/5 * * * *`)
and automatically materialize new workflow runs when due.

Task definitions also accept an optional `compensation_handler`. If a downstream
task fails terminally, succeeded tasks with `compensation_handler` spawn
`<task_key>__compensate` tasks (`SAGA_COMPENSATION_READY` ->
`SAGA_COMPENSATION_COMPLETED`). Tasks that return `{"dynamic_tasks": [...]}` (or
use the built-in `fanout` handler) spawn runtime sub-tasks within the completion
transaction. The built-in `container` handler runs isolated OCI containers.

## Operations endpoints

```text
GET /health
GET /ready
GET /docs
```

`/health` reports process liveness. `/ready` returns HTTP 503 unless PostgreSQL
and Redis are reachable. Interactive OpenAPI documentation is available from
`/docs`.

## DAG analysis semantics

The compatibility field `analysis.maximum_parallelism` is the number of tasks in
the largest level of Kahn's traversal. It is not maximum possible concurrency.
For roots A and B with C and D depending on A, the level width is two, although
B, C, and D can overlap when B takes longer. Validation of a valid DAG takes
O(E + V log V) time and O(V + E) space, assuming constant-cost task keys and hash
operations. Sorting makes the traversal deterministic. A `cyclic_workflow`
error's `task_ids` lists unresolved tasks, including descendants blocked by a
cycle; it is not a list of only the cycle's members.
