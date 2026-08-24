# Retries, timeouts, and dead-letter handling

Every execution attempt has its own durable row. Handler errors, execution
deadlines, and expired leases follow one retry policy. PostgreSQL remains
authoritative; Redis contains only delivery invitations.

## Attempt lifecycle

A successful database claim creates a `RUNNING` attempt with its attempt number,
worker, lease token, and start time. It ends in exactly one of `SUCCEEDED`,
`FAILED`, `TIMED_OUT`, or `ABANDONED`. Output, error classification, retryability,
and completion time stay attached to that attempt even after the task proceeds.

The public attempt-history endpoint never exposes the lease token.

## Failure policy

- `RetryableTaskError`, unexpected handler exceptions, timeouts, and expired
  leases are retriable.
- `PermanentTaskError`, unknown handlers, and invalid handler configuration are
  permanent.
- A retriable attempt with remaining capacity enters `RETRY_WAIT`.
- A retriable attempt that consumes `max_attempts` enters `DEAD_LETTER`.
- A permanent attempt enters `FAILED` immediately without wasting retry capacity.

Terminal task failure or dead-letter exhaustion fails the workflow. A delayed
retry leaves the workflow running.

## Backoff and activation

Each definition stores `retry_base_seconds`, `retry_max_seconds`, and
`retry_jitter_ratio`. Delay doubles per failed attempt, is capped, and receives
deterministic task/attempt-specific jitter. Persisting `next_retry_at` makes the
decision stable across process restarts.

The retry scheduler selects only due tasks from running workflows with `FOR
UPDATE SKIP LOCKED`, performs `RETRY_WAIT -> READY`, and appends `TASK_READY` in
the same transaction. Multiple instances may run without activating a retry
twice. The normal scheduler and transactional outbox handle redispatch.

## Hard execution deadline

The worker races handler completion against the persisted task timeout while it
renews the ownership lease. At the deadline it stops renewing, cancels the
handler cooperatively, persists `TIMED_OUT`, and ignores any late return from a
handler that suppresses cancellation. A late or stale worker result cannot
write task state. External side effects still require the handler-visible
idempotency strategy described in the architecture contract.

## Lease expiry

The reaper records the current attempt as `ABANDONED`, clears ownership, and
uses the same retry/backoff/exhaustion policy as a worker-reported transient
failure. It no longer bypasses backoff by moving an expired task directly to
`READY`.

## Configuration

- `RESILIO_RETRY_SCHEDULER_BATCH_SIZE`
- `RESILIO_RETRY_SCHEDULER_POLL_INTERVAL_SECONDS`

Definition policy is immutable per workflow-definition version.

## Operator replay

`POST /v1/dead-letter-tasks/{task_run_id}/retry` creates a fresh workflow run
from the source run's immutable definition, tenant, and input. The failed run
and dead-letter task remain terminal and queryable. The source receives
`DEAD_LETTER_REPLAY_STARTED`, and the new run's first event records the source
task ID, providing bidirectional audit context without weakening terminal-state
guarantees.
