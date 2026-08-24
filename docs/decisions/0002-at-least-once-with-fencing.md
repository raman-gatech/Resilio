# ADR 0002: At-least-once delivery with fenced ownership

- Status: accepted
- Date: 2026-08-23

## Decision

Resilio promises at-least-once task-message delivery. A successful database
claim creates a time-bounded lease and unique fencing token. Only the current,
unexpired token can heartbeat or commit a task result.

## Consequences

- Duplicate Redis messages are expected and safe.
- Handler side effects still require downstream idempotency.
- Stale workers cannot corrupt state after a task is reassigned.
- We do not claim exactly-once execution.
