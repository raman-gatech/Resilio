# Cancellation, idempotency, and isolation

Overload and fairness controls preserve PostgreSQL's role as Resilio's source
of truth.

## Idempotent submission

`POST /v1/workflow-runs` accepts an optional `Idempotency-Key`. Resilio scopes
the key to `tenant_id` and hashes the canonical request, including the exact
definition, tenant, and input. A tenant/key advisory lock serializes concurrent
duplicates.

- The first request creates the workflow, tasks, events, quota default, and
  idempotency record in one transaction.
- An identical replay returns the original workflow run.
- Reusing the key for a different canonical request returns HTTP 409.
- The same key may be used independently by another tenant.

Handlers receive two keys. `workflow_run_id:task_key` is stable for the logical
operation, while `task_run_id:attempt_number` distinguishes retries. A handler
performing external side effects should pass the logical key to downstream
systems that provide their own idempotency facility.

## Global admission backpressure

Run creation takes a global advisory lock and counts nonterminal tasks before
materializing a run. If the existing count plus the immutable definition's task
count exceeds `RESILIO_GLOBAL_ACTIVE_TASK_LIMIT`, the API returns HTTP 429 with
`Retry-After: 1`. The transaction creates neither a partial run nor an
idempotency record. Manual dead-letter replay uses the same admission gate.

This is an accepted-work limit, not a Redis queue limit: blocked, ready, queued,
running, retry-waiting, and cancellation-requested tasks all consume it until
they become terminal.

## Cancellation

Cancellation locks the workflow before its tasks and records
`WORKFLOW_CANCEL_REQUESTED`. Non-running active tasks transition through
`TASK_CANCEL_REQUESTED` to `TASK_CANCELLED` immediately. Running tasks retain
their lease in `CANCEL_REQUESTED`; the next heartbeat signals the worker to
cancel its handler and atomically closes the task and attempt as `CANCELLED`.
If that worker disappears, the lease reaper closes the task without scheduling
a retry.

The workflow becomes `CANCELLED` after its last executing task closes. Repeated
cancel calls are idempotent. A success committed before cancellation is kept;
once cancellation commits, a late success cannot activate downstream work.
Already succeeded or failed workflows reject cancellation with HTTP 409.

## Tenant quotas and fair scheduling

Each tenant has positive running and queued limits. New tenants receive
`RESILIO_DEFAULT_TENANT_MAX_RUNNING_TASKS` and
`RESILIO_DEFAULT_TENANT_MAX_QUEUED_TASKS`; operators may read or replace limits
through `/internal/tenant-quotas/{tenant_id}`.

The scheduler ranks eligible work with three rules:

1. Rotate across each tenant's first, second, and subsequent candidates, using
   `last_scheduled_at` to favor the least recently served tenant.
2. Inside a tenant, order by effective priority, then creation time and task ID.
3. Add one effective-priority point for each
   `RESILIO_PRIORITY_AGING_SECONDS` spent waiting.

Each candidate revalidates under workflow, task, and tenant-quota locks before
entering `QUEUED`. A full tenant queue does not roll back or delay another
tenant. At claim time, the worker locks the tenant quota and counts `RUNNING`
plus `CANCEL_REQUESTED` tasks; a full tenant remains pending until capacity is
released. Worker-local capacity remains an additional independent limit.

## Configuration

```text
RESILIO_GLOBAL_ACTIVE_TASK_LIMIT
RESILIO_DEFAULT_TENANT_MAX_RUNNING_TASKS
RESILIO_DEFAULT_TENANT_MAX_QUEUED_TASKS
RESILIO_PRIORITY_AGING_SECONDS
```

Defaults favor a convenient local environment. Production operators should set
them from measured workload capacity and monitor saturation before increasing
limits.
