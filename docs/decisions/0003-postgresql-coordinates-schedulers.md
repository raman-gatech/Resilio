# ADR 0003: PostgreSQL coordinates concurrent schedulers

- Status: accepted
- Date: 2026-08-23

## Decision

Multiple scheduler, retry-scheduler, dispatcher, and reaper instances coordinate
using PostgreSQL row locks, `FOR UPDATE SKIP LOCKED`, conditional updates, and
unique constraints. Resilio does not introduce a separate consensus system in
v1.

## Consequences

- Control-plane services can scale horizontally without a single leader.
- Correct transaction boundaries are tested explicitly.
- Database contention is measured before introducing more complex coordination.
- Raft remains a separate stretch experiment rather than a v1 dependency.
