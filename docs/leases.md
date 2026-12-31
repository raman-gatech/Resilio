# Leases, heartbeats, ownership checks, and recovery

Worker ownership is time-bounded. A worker ID identifies a process across
reconnects, while a random lease token identifies one specific claim attempt.
PostgreSQL remains authoritative for both.

Tokens are random UUIDs, not monotonic fencing counters. Equality, worker
assignment, expiry, and state checks protect PostgreSQL transitions only. An
external service does not automatically reject stale effects; handlers need
idempotent operations or downstream coordination.

## Claim and renewal

A distributed claim commits these changes together:

1. validate `QUEUED -> RUNNING` and worker capacity;
2. increment `attempt_count`;
3. assign the worker;
4. generate a new random lease token;
5. set `lease_expires_at`;
6. create the durable `RUNNING` attempt;
7. consume worker capacity and append `TASK_CLAIMED`.

The database requires lease token and expiry to be both present or both null.
During a handler, the worker renews the task lease before expiry. The worker
also updates its independent registry heartbeat while polling or executing.

## Ownership-checked writes

Success, failure, and task-heartbeat transactions require all of the following:

- the attempt is current and running; cancellation acknowledgments are allowed
  while the task is `CANCEL_REQUESTED`;
- assigned worker ID matches;
- lease token matches;
- current time is strictly before `lease_expires_at`.

The boundary rule is therefore `now >= lease_expires_at` means expired. A token
from an earlier attempt cannot commit after recovery assigns a new token, even
if the old handler later returns successfully.

## Reaper

The independent reaper marks an `ONLINE` worker `DEAD` when its registry
heartbeat crosses the configured threshold. It separately recovers expired
running tasks in workflow-serialized transactions:

```text
RUNNING -> RETRY_WAIT -> READY
        -> DEAD_LETTER (when attempts are exhausted)
```

Recovery marks the attempt `ABANDONED`, releases the former worker's capacity,
clears assignment and lease, and appends `TASK_LEASE_EXPIRED`. The shared retry
policy then persists backoff or dead-letters an exhausted task. Once due, the
retry scheduler emits readiness and the normal scheduler creates a new queue
event and outbox row. Multiple reapers may run: revalidation under row locks
ensures one recovery transition.

Exhausting an ordinary task's attempts fails the workflow and invokes the same
ordinary-work cancellation and compensation path as a terminal explicit failure.
Compensation tasks can retry while the workflow remains `FAILED`.

Dead workers can reconnect with the same stable UUID. Registration moves the
worker back to `ONLINE` without resetting completed/failed counters.

## Redis pending recovery

Workers use `XAUTOCLAIM` before reading new messages. A delivery idle for at
least the configured threshold moves from a silent consumer to a live one. The
database state still decides whether that delivery can claim; stale or duplicate
messages are acknowledged without invoking a handler. If the original message
is acknowledged before database recovery, the scheduler's new outbox event
provides another delivery after the lease becomes `READY` and is queued again.

Retry behavior is documented in [`retries.md`](retries.md).

## Configuration

- `RESILIO_TASK_LEASE_DURATION_SECONDS`
- `RESILIO_TASK_LEASE_HEARTBEAT_SECONDS`
- `RESILIO_WORKER_HEARTBEAT_SECONDS`
- `RESILIO_WORKER_PENDING_IDLE_MS`
- `RESILIO_WORKER_DEAD_AFTER_SECONDS`
- `RESILIO_REAPER_BATCH_SIZE`
- `RESILIO_REAPER_POLL_INTERVAL_SECONDS`

The task heartbeat interval must be shorter than the task lease. Deployment
values must also allow realistic scheduling and network pauses before declaring
healthy workers dead.
