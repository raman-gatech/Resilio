# ADR 0005: Monorepo with mandatory quality gates

- Status: accepted
- Date: 2026-08-23

## Decision

Backend, frontend, infrastructure, tests, documentation, and benchmark tooling
live in one repository. CI gates formatting, linting, type checking, unit tests,
integration tests, migration validation, frontend tests, and container builds.

## Consequences

- Cross-layer changes can be reviewed and tested atomically.
- Shared API contracts can be validated in one pipeline.
- Changes are not released while a required gate is red.
- Slow reliability and load jobs may run separately, but both remain part of
  release verification.
