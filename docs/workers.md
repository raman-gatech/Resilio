# Redis dispatch and worker contract

Task delivery uses a Redis Streams consumer group while PostgreSQL remains the
only execution authority.

## Delivery and claim sequence

The scheduler commits `READY -> QUEUED`, its execution event, and an outbox row
atomically. The dispatcher publishes the task-run and outbox delivery IDs to
`resilio:tasks`. Workers consume through the shared `resilio-workers` group. A
message is an invitation to attempt a claim; it does not grant ownership.

For each delivery, a worker:

1. locks the workflow run, task run, and its own worker row;
2. verifies the task is `QUEUED`, the worker is `ONLINE`, and capacity remains;
3. commits `RUNNING`, assignment, capacity use, and `TASK_CLAIMED` together;
4. generates a fenced lease and renews it while invoking the handler;
5. creates and later closes one durable attempt-history row;
6. commits success, retry, or failure only with the current, unexpired token;
7. releases capacity and acknowledges after the transaction commits.

Duplicate messages are safe because only the first transaction can perform
`QUEUED -> RUNNING`. A later claim observes `RUNNING` or a terminal state,
executes no handler, and acknowledges its stale delivery.

## Worker identity and capacity

Workers use stable UUIDs configured with `RESILIO_WORKER_ID`. Registration is
an upsert: reconnecting updates hostname, heartbeat time, capacity, and metadata
without resetting execution counters. PostgreSQL constraints prevent negative
capacity and `active_tasks > capacity`.

The standard image registers three handlers:

- `noop`: returns immediately;
- `echo`: returns the workflow input;
- `sleep`: sleeps for a configured duration bounded to 60 seconds.

Unknown handlers are permanent failures. Explicit or unexpected transient
errors enter persisted retry backoff, execution deadlines become `TIMED_OUT`,
and exhausted transient errors enter `DEAD_LETTER`. The Redis delivery is
acknowledged only after that disposition commits. The complete policy is in
[`retries.md`](retries.md).

The transactional outbox closes the scheduler-to-Redis crash gap; see
[`outbox.md`](outbox.md). Duplicate publication remains intentional and safe.

Continuous heartbeats, leases, pending-message reclamation, fencing, and
dead-worker recovery are specified in [`leases.md`](leases.md).

## Local topology

Docker Compose runs one scheduler, one retry scheduler, and two workers with
capacity four each. The
isolated integration profile additionally runs Redis on port `56379` and
PostgreSQL on `55432`; `make backend-integration` supplies both test URLs and
flushes Redis around every test.
