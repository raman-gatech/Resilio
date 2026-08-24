# Transactional outbox and dispatcher contract

The transactional outbox closes the PostgreSQL-to-Redis dual-write gap. The
scheduler never publishes directly to Redis. It commits task state, execution
history, and a durable transport intent together; a separate dispatcher
reconciles those intents with Redis Streams.

## Atomic scheduling

For every `READY -> QUEUED` transition, the scheduler creates exactly one
`TASK_QUEUED` execution event and one outbox row referencing that event in the
same PostgreSQL transaction. The unique `execution_event_id` constraint makes
the transport intent singular for that queue transition. Rollback removes the
task transition, execution event, and outbox row together.

An outbox row stores its workflow and task IDs, transport payload, creation
time, publication-attempt count, last attempt/error, successful publication
time, and Redis message ID. A partial PostgreSQL index keeps scans of
unpublished rows bounded.

## Dispatcher algorithm

Each dispatcher iteration processes at most the configured number of rows in
one transaction:

```text
BEGIN
1. select the oldest unpublished rows with FOR UPDATE SKIP LOCKED
2. increment publication_attempts and set last_attempt_at for the batch
3. concurrently publish each task_run_id and outbox delivery_id to Redis Streams
4. record per-row errors; after each acknowledgement, set its published_at and message ID
COMMIT
```

On a transport error, the dispatcher records the error but leaves
`published_at` null. Reconciliation retries it on a later poll. Multiple
dispatchers safely select different batches through `SKIP LOCKED`. A process
death after one or more Redis acknowledgements rolls back the entire batch and
may replay those deliveries; conditional PostgreSQL claims fence every replay.

## Crash semantics

There are three relevant boundaries:

| Failure point | Durable outcome | Recovery |
|---|---|---|
| Before scheduler commit | No queue transition or outbox row | Scheduler can select the still-`READY` task |
| After scheduler commit, before Redis publish | Unpublished outbox row | Any dispatcher publishes it after start/restart |
| After Redis publish, before dispatcher commit | Redis message exists; outbox remains unpublished | Replay may publish a duplicate; PostgreSQL permits one worker claim |

This is at-least-once delivery. Resilio does not claim exactly-once transport or
handler side effects. The worker's conditional `QUEUED -> RUNNING` transaction
prevents two deliveries from invoking the handler twice inside Resilio; handlers
that call external systems still need the logical idempotency key defined in the
architecture contract.

## Operational configuration

The dispatcher is an independent Compose service configured by:

- `RESILIO_DISPATCHER_BATCH_SIZE` (default `100`);
- `RESILIO_DISPATCHER_POLL_INTERVAL_SECONDS` (default `0.25`);
- the shared database, Redis URL, stream, and consumer-group settings.

Redis outages do not stop the scheduler from committing runnable tasks. The
dispatcher remains alive, records failed attempts, and resumes automatically
when Redis returns.
