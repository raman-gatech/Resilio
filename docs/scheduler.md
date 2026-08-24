# Scheduler and state-machine contract

Resilio uses a transactional scheduler, Redis Streams delivery, distributed
workers, lease recovery, and delayed retries. PostgreSQL remains the source of
truth.

## Explicit state machines

Workflow and task transitions are declared in code rather than inferred from
arbitrary status assignments. Terminal workflow and task states have no outgoing
transitions. Every transition service validates its source and target before
mutating a model.

The scheduler owns only this transition:

```text
READY -> QUEUED
```

The basic execution service owns:

```text
QUEUED -> RUNNING -> SUCCEEDED
```

Dependency completion owns:

```text
BLOCKED -> READY
```

Lease recovery owns `RUNNING -> RETRY_WAIT` (or exhausted `DEAD_LETTER`) after
fencing the expired token. The retry scheduler owns due `RETRY_WAIT -> READY`.
See [`leases.md`](leases.md) and [`retries.md`](retries.md).

Cancellation owns active task transitions through `CANCEL_REQUESTED` and
`CANCELLED`; it uses the same transition functions rather than updating status
strings directly. Full control semantics are in [`controls.md`](controls.md).

## Fair concurrent scheduling

Each scheduler iteration first reads a ranked candidate snapshot. Effective
priority is the task priority plus one point for every configured aging
interval spent waiting. Candidates are interleaved by their rank within each
tenant, then by the tenant's least-recent scheduling time, effective priority,
creation time, and task ID. This preserves priority and FIFO ordering inside a
tenant while preventing a continuously busy tenant from monopolizing a batch.

The ranked candidates are persisted in one bounded transaction:

```text
BEGIN
1. resolve candidate workflow identities
2. lock workflows in ID order, then READY tasks, then tenant quotas in ID order
3. revalidate workflow RUNNING and task READY under those locks
4. count each selected tenant's currently QUEUED tasks once
5. skip candidates whose tenant queue limit is full
6. transition up to batch-size tasks to QUEUED and set queued_at
7. update each accepted tenant's last-scheduled timestamp
8. allocate ordered TASK_QUEUED events from the locked workflow rows
9. insert one uniquely linked outbox row per execution event
COMMIT
```

The locked revalidation makes stale snapshots harmless: two schedulers may
inspect the same candidate, but only one can commit `READY -> QUEUED`. A full
tenant queue skips that tenant's candidates without rolling back accepted work
for other tenants. Deterministic lock ordering preserves the
workflow-to-task-to-quota lock contract.

The scheduler has no Redis dependency. The independent dispatcher publishes
committed outbox rows and records acknowledgement afterward. Its locking,
replay, and crash rules are documented in [`outbox.md`](outbox.md).

## Event ordering

Every workflow run stores `next_event_sequence`. Appending an event atomically
increments that value with `UPDATE ... RETURNING`, then writes the event using
the reserved sequence in the same transaction. Transaction rollback returns the
sequence reservation as well as the state change, so no committed transition
can lack its event.

The unique `(workflow_run_id, sequence)` constraint is the final database guard
against ambiguous event ordering.

## Completion transaction

Successful task completion performs:

```text
BEGIN
1. resolve the task's workflow
2. lock the workflow run
3. lock and validate the RUNNING task
4. transition it to SUCCEEDED and append TASK_SUCCEEDED
5. lock child task runs in task-key order
6. decrement each child dependency counter exactly once
7. transition zero-count children to READY and append TASK_READY
8. determine whether every task is now SUCCEEDED
9. if complete, transition the workflow and append WORKFLOW_SUCCEEDED
COMMIT
```

The workflow row serializes completion to preserve correctness.
This guarantees two terminal tasks finishing simultaneously cannot both miss
workflow completion. Benchmarks identify this row as the remaining wide-workflow
saturation point. A counter-based optimization would require equivalent event
ordering and exactly-one terminal workflow transition guarantees.

Task and child locks are acquired in deterministic order. A task can decrement
its children only while changing from `RUNNING` to `SUCCEEDED`; a replay after
commit sees a terminal source state and is rejected before touching counters.

## Concurrency evidence

The PostgreSQL integration suite proves:

- two schedulers queue 20 independent roots exactly once;
- queue-event count equals scheduled-task count;
- event sequences remain unique under concurrent allocation;
- a linear `A -> B -> C` workflow activates and completes in order;
- simultaneous fan-in parent completion decrements `2 -> 1 -> 0` and activates
  the child once;
- simultaneous terminal completions produce one successful workflow transition;
- blocked tasks and tasks belonging to terminal workflows are not scheduled.

Worker delivery, claim, capacity, and duplicate-message guarantees are
documented in [`workers.md`](workers.md).
