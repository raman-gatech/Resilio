# ADR 0002: At-least-once delivery with fenced ownership

- Status: accepted
- Date: 2026-08-23

## Decision

Resilio promises at-least-once task-message delivery. A successful database
claim creates a time-bounded lease and random UUID lease token. Only the current,
unexpired token can heartbeat or commit a task result.

## Consequences

- Duplicate Redis messages are expected and safe.
- Handler side effects still require downstream idempotency.
- Stale workers cannot commit orchestrator state after a task is reassigned.
- Tokens are not monotonic fencing counters and do not fence external services.
- We do not claim exactly-once execution.
