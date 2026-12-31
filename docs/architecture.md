# Resilio v1 architecture contract

This document defines the behavior Resilio v1 must preserve. Implementation
details can evolve, but changing an invariant or public contract requires an
architecture decision record (ADR), updated tests, and updated verification
documentation.

## Scope

Resilio v1 includes the complete core orchestration engine, operations console,
observability, failure-injection suite, reproducible benchmarks, Docker-based
local deployment, and CI. Stretch features are listed separately so they do not
weaken the core correctness work.

## Service boundaries

```text
Clients
   |
   v
API / Control Plane --------------------> WebSocket event stream
   |
   v
PostgreSQL <---- Scheduler / Retry Scheduler / Lease Reaper
   |
   +---- transactional outbox ----> Dispatcher ----> Redis Streams
                                                     |
                                                     v
                                                Worker pool

All services ----> structured logs / OpenTelemetry / Prometheus
Operations UI ---> public API and WebSocket event stream
```

Services have deliberately narrow responsibilities:

- **API:** validation, workflow lifecycle requests, read models, and live-event
  connections. It does not execute tasks.
- **Scheduler:** atomically selects runnable tasks, marks them queued, and
  creates outbox records. Multiple scheduler instances are supported.
- **Dispatcher:** publishes unpublished outbox records to Redis Streams and
  records publication. Publication can repeat.
- **Worker:** consumes messages, atomically claims eligible task runs, executes
  registered handlers, renews leases, and reports ownership-checked results.
- **Lease reaper:** expires abandoned leases and moves recoverable work into the
  retry lifecycle.
- **Retry scheduler:** activates retry-wait tasks once their persisted delay has
  elapsed.
- **Operations UI:** displays authoritative execution state and exposes approved
  control actions; it is not a source of truth.

## Data authority and consistency

PostgreSQL is authoritative for definitions, runs, task state, dependency
counters, attempts, leases, idempotency, tenants, worker state, outbox records,
and execution events. Redis contains only delivery messages. Unpublished outbox rows
survive a Redis outage. Already-published messages lost with Redis are not
automatically reconstructed by the current dispatcher; operators must reconcile
queued work. Redis persistence and backup remain necessary.

Resilio provides at-least-once delivery, not exactly-once execution. Queue
messages may be delivered more than once. Correctness comes from transactional
claims, unique constraints, random lease tokens, and handler-visible idempotency
keys.

All timestamps are timezone-aware UTC values. Public identifiers are UUIDs.
Mutable rows carry an integer revision where optimistic coordination is useful;
critical queue/claim/completion operations use explicit PostgreSQL locking and
conditional updates.

## Workflow state machine

States:

```text
PENDING -> RUNNING -> SUCCEEDED
                   -> FAILED
                   -> CANCEL_REQUESTED -> CANCELLED
```

Terminal states are `SUCCEEDED`, `FAILED`, and `CANCELLED`. No terminal state
can transition back into an active state. A run moves to `SUCCEEDED` only when
every required task is successful. A terminal task failure moves its workflow
to `FAILED` unless cancellation already has precedence under the rule below.

## Task state machine

States:

```text
BLOCKED -> READY -> QUEUED -> RUNNING -> SUCCEEDED
                                  |----> RETRY_WAIT -> READY
                                  |----> FAILED
                                  |----> DEAD_LETTER

BLOCKED/READY/QUEUED/RUNNING/RETRY_WAIT -> CANCEL_REQUESTED -> CANCELLED
```

`SUCCEEDED`, `FAILED`, `DEAD_LETTER`, and `CANCELLED` are terminal. Every state
change appends an execution event in the same database transaction.

## Dependency invariant

Each task run stores `remaining_dependencies`, initialized to its number of
parents. Root tasks start `READY`; other tasks start `BLOCKED`. A successful
parent completion decrements each child exactly once within the same
transaction. A child becomes `READY` if and only if the counter reaches zero.
The database rejects negative counters.

Concurrent parent completions must lock or conditionally update the child row.
A unique dependency-completion record (or an equivalent idempotent mechanism)
prevents the same parent completion from decrementing a child twice.

## Queueing and outbox transaction

The scheduler performs the following atomically:

```text
BEGIN
1. select eligible READY task runs with FOR UPDATE SKIP LOCKED
2. enforce tenant, queue, priority, and capacity rules
3. move selected tasks to QUEUED
4. append TASK_QUEUED execution events
5. insert one uniquely keyed outbox event per queue transition
COMMIT
```

The dispatcher may publish an outbox event multiple times. It must never mark
an event published before Redis acknowledges the write. A reconciliation path
retries all unpublished records after restart.

## Claim and lease transaction

A worker message is an invitation to claim, not authority to execute. Claiming
performs a conditional transition from `QUEUED` to `RUNNING`, assigns the
worker, creates a new unpredictable lease token, sets lease expiry, increments
the attempt count, creates an attempt row, and appends `TASK_CLAIMED` in one
transaction. Only one worker can win.

Heartbeats extend a lease only when task ID, worker ID, current attempt, and
lease token all match. Capacity accounting changes in the same transaction as
claim and terminal completion.

## Fenced completion transaction

Task completion is atomic:

```text
BEGIN
1. lock workflow run, then task run
2. verify RUNNING state, worker, attempt number, and lease token
3. reject expired or stale ownership
4. write task and attempt result
5. decrement child dependency counters idempotently
6. activate children whose counters reached zero
7. append all execution events
8. derive workflow terminal state when applicable
9. release worker capacity
COMMIT
```

A worker response received after its lease is replaced is rejected even if the
handler actually finished. This protects database results, not external effects.

## Retry and timeout semantics

Retryability is classified by a handler-independent error taxonomy with an
explicit handler override. Retriable failures transition to `RETRY_WAIT` with a
persisted `next_retry_at` calculated using capped exponential backoff and
jitter. Attempt exhaustion transitions to `DEAD_LETTER`; permanent failures
transition to `FAILED`. Every attempt remains queryable.

Timeout is enforced by the worker and guarded by the lease reaper. Timeout does
not let a stale worker write a late success. Retry activation is safe across
multiple retry schedulers through row locking and conditional transitions.

## Cancellation precedence

Cancellation is durable and cooperative:

1. The API atomically changes an active workflow to `CANCEL_REQUESTED`.
2. Tasks that have not committed success are marked `CANCEL_REQUESTED` or
   `CANCELLED` according to whether they are executing.
3. A task success committed before the cancellation transaction remains
   `SUCCEEDED`.
4. Once cancellation commits, later completion from an executing task is
   rejected and that task proceeds to `CANCELLED`.
5. No downstream task is activated after cancellation commits.
6. The workflow becomes `CANCELLED` after all executing tasks are terminal.

This database commit-order rule makes the completion/cancellation race
deterministic.

## Idempotency

Workflow creation accepts an idempotency key scoped to a tenant. The database
stores `(tenant_id, idempotency_key, request_hash, workflow_run_id)` under a
unique constraint. Repeating an identical request returns the existing run;
reusing the key with a different request returns a conflict.

Handlers receive both a stable logical-operation key and an attempt key:

- logical operation: `workflow_run_id:task_key`
- attempt: `task_run_id:attempt_number`

Handlers that cause external side effects are responsible for passing the
logical key to downstream systems that support idempotency.

## Public API baseline

```text
POST   /v1/workflow-definitions
GET    /v1/workflow-definitions/{id}
POST   /v1/workflow-runs
GET    /v1/workflow-runs/{id}
GET    /v1/workflow-runs/{id}/tasks
POST   /v1/workflow-runs/{id}/cancel
GET    /v1/workflow-runs/{id}/events
POST   /v1/workflow-schedules
GET    /v1/workflow-schedules
DELETE /v1/workflow-schedules/{id}
GET    /v1/task-runs/{id}/attempts
GET    /v1/workers
GET    /v1/dead-letter-tasks
POST   /v1/dead-letter-tasks/{id}/retry
GET    /health
GET    /ready
GET    /metrics
WS     /v1/events
```

Dead-letter retry creates a fresh immutable run rather than reopening the
terminal source run. The operations console exposes the same command.

Internal worker endpoints are namespaced under `/internal`. Public tenant API
keys and worker credentials are separate once authentication is enabled.

## Multi-tenancy and backpressure

All workflow runs belong to a tenant. The scheduler enforces per-tenant queued
task limits and workers enforce per-tenant running-task limits. Global
active-task admission prevents unbounded accepted work. APIs return an explicit
retryable overload response rather than silently accepting work that cannot be
scheduled safely.

Priority is evaluated only among otherwise eligible work. Tenant fairness and
aging prevent a steady high-priority tenant from starving all other tenants.

## Observability contract

The API exposes process liveness and PostgreSQL/Redis readiness; every process
exposes Prometheus metrics, whose scrape state supplies independent process
reachability. Logs are JSON and carry service, event, workflow run ID, task run
ID, worker ID, attempt, trace ID, and span ID when those fields exist. Trace
context propagates from the API through persisted workflow state, scheduler,
outbox, dispatcher, Redis message, worker claim, handler, and completion.

The UI and dashboards display measured state. No benchmark value is hard-coded
or presented as a real result.

## Extended capabilities

- **Cron scheduling (`workflow_schedules`):** Durable 5-field UTC cron schedules evaluated atomically under `FOR UPDATE` locks by the scheduler loop.
- **Dynamic fan-out:** Completed tasks may emit `{"dynamic_tasks": [{"id": "...", "handler": "...", "input": {...}}]}` (or use the `fanout` handler) to spawn runtime sub-tasks and adjust `WorkflowRun.remaining_tasks` transactionally.
- **Sagas & compensation:** Task definitions may declare an optional `compensation_handler`. When a workflow transitions to `FAILED`, succeeded tasks with a `compensation_handler` create explicitly marked compensation tasks and emit `SAGA_COMPENSATION_READY`. Readable generated names have bounded collision-safe fallbacks. `SAGA_COMPENSATION_COMPLETED` is emitted only after all compensation succeeds and ordinary work has stopped; the workflow remains `FAILED`.
- **Isolated container task execution:** The `container` worker handler executes tasks inside isolated OCI containers (`docker run --rm --network none`) with CPU and memory limits.
- **Kubernetes / Helm packaging:** Deployable Helm chart under [`deploy/helm/resilio/`](../deploy/helm/resilio/).

## Ordinary failure and compensation

A terminal ordinary-task failure or exhausted lease atomically marks the run
`FAILED`, cancels blocked/ready/queued/retry-wait ordinary tasks, and requests
cooperative cancellation of running ordinary tasks. Queued stale deliveries
cannot claim work on a failed run. Only rows with `is_compensation = true` can
be scheduled, claimed, or retried while a run is failed. Compensation results
cannot spawn normal fan-out or activate static dependencies.

On a running workflow `remaining_tasks` counts unfinished ordinary work. On a
failed workflow it counts compensation tasks that have not succeeded. An empty
compensation set does not create a compensation-completed event. Failed or
dead-letter compensation requires operator intervention and is not reported as
success. A late normal callback only acknowledges cancellation and releases
capacity. The completion event waits for such cancellation acknowledgments (or
lease recovery), even if compensation finishes first.

Compensation is best-effort application code, not a database rollback. Handlers
can run concurrently; reverse creation order is not a strict execution order.
Only succeeded static tasks with configured compensation handlers are covered.
Running tasks may already have performed external effects, and lease expiry or
cooperative cancellation cannot undo them. Handlers must make side effects and
compensation idempotent. See the migration guidance in the audit report.
