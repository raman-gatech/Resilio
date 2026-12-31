# Core architecture and interview walkthrough

Resilio is a locally tested distributed workflow orchestrator. Its strongest
demonstration is the transaction boundary between scheduling, delivery, and
ownership, followed by recovery of an abandoned task. Deployment templates and
advanced workflow features are additional scope, not proof of production use.

## Follow one task

1. The API validates a versioned DAG and materializes a run. Roots are `READY`;
   other tasks are `BLOCKED` with persistent dependency counts.
2. The scheduler locks the workflow, task, and tenant quota rows, moves eligible
   work to `QUEUED`, and inserts an outbox event in one PostgreSQL transaction.
3. The dispatcher publishes that event to Redis Streams and records publication
   in PostgreSQL. These two systems do not share a transaction.
4. A worker consumes a delivery, then claims the task in PostgreSQL. It checks
   workflow eligibility, queued state, and capacity, creates an attempt with a
   fresh random UUID lease token, and executes the handler outside the transaction.
5. Completion validates ownership and expiry, stores results, releases capacity,
   and activates newly unblocked children atomically. Normal completion updates
   the remaining-task counter; the final success completes the run.

## Explain the two crash windows

If Redis accepts publication but the dispatcher crashes before committing
`published_at`, its restart republishes the same event. Duplicate delivery is
expected. A second delivery cannot make an already-running or finished task
transition from `QUEUED` again. The integration test
`test_crash_after_publish_replays_and_executes_handler_once` exercises this window.

If worker A's lease expires, the reaper marks its attempt `ABANDONED`, releases
capacity, and persists a retry delay if attempts remain. After retry activation
and scheduling, worker B claims a new attempt with token B. Worker A's late
completion with token A fails equality, assignment, or expiry checks. Tokens are
random UUIDs, not monotonic fencing counters.

If worker A sent an email or charged a payment before dying, rejecting its late
database result does not undo that effect. A stable logical-operation key only
helps when the external recipient enforces deduplication. Neither Redis delivery
nor arbitrary handler side effects are exactly once.

## Failure, fan-out, and compensation

A terminal ordinary failure stops new ordinary work and requests cancellation
of running work. Only explicitly marked compensation may proceed while the
workflow remains `FAILED`. Compensation can retry; its completion cannot spawn
ordinary work. The completion event waits for successful compensation and
ordinary-task quiescence. Compensation is best effort, can run concurrently,
and is not an atomic rollback of external effects.

## Explain the measurements with their limits

Each historical baseline and optimized campaign contains 6,000 independent
`noop` tasks: five worker counts, three repeats, and 400 tasks per repeat.
The two-worker subsets each contain 1,200 tasks. Mean throughput is 81.098 to
122.417 tasks/s, and pooled scheduling p95 is 4605.293 to 459.709 ms. These
local Docker measurements bundle batching, lock-order, quota-counting, and
event-allocation changes. They do not isolate a single optimization.

The separate final campaign reports 116.192 tasks/s at two workers and one
11.968-second kill-to-success recovery. Neither is a production SLA. More
workers do not produce linear scaling on this workload. All three reports
record `git_revision: uncommitted`, limiting exact source reconstruction.
The audit verifies the saved arithmetic, not a new performance experiment.

## Concepts to defend

- The outbox removes a lost-message database/queue dual-write window; it allows
  duplicate publication and holds a database transaction open during publication.
- `SKIP LOCKED` avoids waiting on a selected task but does not eliminate
  workflow-row serialization, tenant coordination, or database contention.
- Lease expiry controls database ownership, not whether a remote process is
  still physically executing. External effects can overlap across attempts.
- Kahn traversal validates the DAG. `maximum_parallelism` is a compatibility
  field for largest topological level, not maximum possible concurrency.
- Durable execution events provide replayable evidence; observing one successful
  crash recovery does not prove every possible failure ordering.
- Authentication and quotas are implemented, but neither a local integration
  suite nor deployment files establish a production security review.

## Scope to explain only when asked

Cron, dynamic fan-out, compensation, tenant fairness, observability, the container
handler, Helm, and Terraform remain implemented. Describe only deployments and
failure experiments actually performed. The container handler requires a Docker
CLI and daemon; the normal worker image does not configure those automatically.
Do not describe it as a complete untrusted-code sandbox. AWS and Helm artifacts
are deployment templates requiring separate validation.
