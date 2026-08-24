# ADR 0001: PostgreSQL is authoritative

- Status: accepted
- Date: 2026-08-23

## Decision

PostgreSQL owns all durable workflow, task, attempt, dependency, lease,
idempotency, worker, outbox, and audit state. Redis Streams transports task
notifications but does not determine authoritative execution state.

## Consequences

- Redis loss cannot erase accepted workflow state.
- Queue messages are hints that workers must validate through a database claim.
- The dispatcher can reconstruct pending publications from the outbox.
- PostgreSQL transaction design and contention are central performance concerns.
