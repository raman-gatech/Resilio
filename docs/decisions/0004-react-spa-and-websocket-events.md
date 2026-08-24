# ADR 0004: React operations SPA with WebSocket events

- Status: accepted
- Date: 2026-08-23

## Decision

The operations console is a React and TypeScript single-page application. It
uses HTTP APIs for commands and snapshots, then consumes a versioned WebSocket
event feed for low-latency updates. Disconnects trigger bounded reconnect and a
fresh HTTP snapshot so event loss cannot leave the UI permanently stale.

## Consequences

- The backend remains the source of truth for every displayed state.
- WebSocket events can be transient because reconnection rehydrates snapshots.
- API and event payloads require explicit versioned schemas and contract tests.
- The frontend is independently buildable and testable.
