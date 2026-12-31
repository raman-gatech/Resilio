# Resilio technical audit

Date: December 31, 2026. Base revision: `1b5abce4f1cc0443b9e4d8bb912358126df02b9b`.
Local branch: `audit/resilio-correctness-2026-12-31`.

The mixed fan-out/compensation defect is confirmed and repaired locally. The
repair also addresses stuck compensation retries, unsafe generated task names,
and compensation outputs spawning ordinary work. The backend passes **169 tests**
(92 unit/property and 77 PostgreSQL/Redis integration), versus 148 before changes.
Frontend checks and all six browser cases pass. No working feature was removed.

The terminal-lease-expiry claim in the second PDF is **incorrect for this base
revision**: the reaper already invokes compensation. A new regression passes
before and after the repair. Its failure path now shares ordinary-work cleanup
with explicit terminal failure.

The initial audit was completed locally. The user subsequently authorized a final
review, commit, branch push, and pull request. This follow-up does not merge the
branch or deploy the application/site. No resume or historical benchmark edits
were performed. Antigravity's Debatrix work is outside this audit.

## Inputs and method

Read both PDFs completely before implementation changes:

- `Resilio_SWE_Audit.pdf`: both pages, from the user's Downloads directory.
- `Resilio_Deep_Review.pdf`: all four pages, from the user's Downloads directory.

The clean starting checkout exactly matched the PDFs' referenced revision.
Findings were checked against current source and regression tests, not accepted
solely from the PDFs. A separate local checkout preserves other project work.

Tests used audit-owned PostgreSQL 17 and Redis 7.4 Docker containers on random
loopback ports, with temporary storage. Integration fixtures truncate and flush
these isolated instances only. No existing application database was reset. Audit API, PostgreSQL, and Redis
containers were removed after validation; the local built image remains available.

## Findings from the PDFs

| ID | Finding | Independent verdict and disposition |
|---|---|---|
| F01 | PostgreSQL is authoritative; Redis transports deliveries | Confirmed. Scheduler atomically commits queue state and outbox rows. Added a short README walkthrough and `docs/interview-guide.md`. |
| F02 | UUID lease tokens are not monotonic fencing counters | Confirmed. Implementation uses `uuid4()` and equality/worker/expiry checks. Kept it; corrected README, architecture/lease docs, deployment discussion, and local GitHub Pages sources. |
| F03 | Publication can repeat after a dispatcher crash | Confirmed. Redis publication occurs inside the database transaction holding outbox locks. Existing crash-after-publish regression passes; no replacement queue was introduced. |
| F04 | External effects are not exactly once | Confirmed limitation. A late result can be rejected after an email or charge already happened. Documented recipient-enforced idempotency; did not claim leases undo side effects. |
| F05 | Benchmark gains need narrower context | Confirmed. Recomputed saved mean rates and pooled scheduling p95 from raw samples. Each version has 6,000 tasks; the quoted two-worker subsets have 1,200 each. Several changes were bundled. |
| F06 | Final 116.192 tasks/s differs from optimization pair's 122.417 | Confirmed: separate campaigns. Labels now distinguish them. No raw JSON, CSV, or historical charts changed. |
| F07 | Advanced modules should remain but not lead the interview story | Accepted with source review. Preserved cron, fan-out, compensation, quotas, container handler, Helm, Terraform, and observability. Added a core-first explanation and deployment limits. |
| F08 | `dynamic_handler` conflates fan-out and compensation on failed runs | Confirmed by PostgreSQL regressions. Added persisted `is_compensation`; candidate SQL, locked rechecks, claims, and retry activation agree on eligibility. No suffix-based privilege checks. |
| F09 | Ordinary READY/QUEUED/RUNNING work can survive terminal failure | Confirmed. Failure cancels unstarted work and requests cooperative cancellation of running ordinary work, with or without compensation configured. Stale queued deliveries cannot claim. |
| F10 | Late normal completion corrupts compensation accounting | Confirmed. Normal callbacks acknowledge cancellation without decrementing compensation or spawning children. Completion notification waits for successful compensation and ordinary-task quiescence, and is emitted once under the workflow lock. |
| F11 | Terminal lease expiry omits compensation scheduling | **Not confirmed; contradicted by source and a passing pre-fix integration test.** The original reaper already called `_trigger_saga_compensations`. Consolidated both failure paths for consistent ordinary-work cleanup. |
| F12 | `maximum_parallelism` is max Kahn level size, not maximum concurrency | Confirmed with A/B roots and C/D depending on A. Compatibility field remains; API description and UI now say largest topological level. Added regression. |
| F13 | Cycle diagnostic IDs include blocked descendants | Confirmed with A↔B and C depending on B. Preserved error code and IDs; clarified unresolved-task semantics without a new cycle algorithm. Added regression. |
| F14 | O(V+E) comment omits sorting | Confirmed. Valid-DAG bound is O(E + V log V) time and O(V+E) space under ordinary hash/key assumptions. Corrected comment/docs; deterministic traversal unchanged. |
| F15 | Reassignment and duplicate-delivery guarantees require real checks | Existing expiry-boundary, stale-token, concurrent-claim, replay, scheduler, and worker integration tests all pass on PostgreSQL/Redis. This is tested coverage, not a proof of every possible failure ordering. |

The original combined feature test creates separate fan-out and saga workflows.
It remains useful but did not test the same-workflow interaction; the new mixed
regressions cover that missing case.

## Additional findings

| ID | Additional issue | Evidence and action |
|---|---|---|
| A01 | Compensation retries stay in `RETRY_WAIT` | Retry scheduler admitted only RUNNING workflows. A new pre-fix regression failed; role-aware FAILED-workflow retry activation now passes. |
| A02 | Compensation output can create normal fan-out | A new pre-fix regression failed. Compensation completion now bypasses ordinary fan-out and dependency activation. |
| A03 | A user task can shadow `<parent>__compensate` | A legitimate static task with that name caused compensation to be silently skipped. New regression failed before repair. Generated IDs are deterministic per parent/role; bounded fallback keys avoid user-name collisions. |
| A04 | Valid 120-character task keys break generated inserts | Both fan-out and compensation exceeded persisted VARCHAR(120); two pre-fix regressions reproduced PostgreSQL errors. Bounded generated keys now pass. |
| A05 | Lock order differs between execution, retry, and heartbeat paths | Source-confirmed inversion: retry selected locked tasks before event allocation locked the workflow; heartbeat locked task/worker without workflow. Aligned workflow→task→worker where applicable. Existing concurrency suites pass; this change is not a throughput optimization. |
| A06 | Historical source provenance is incomplete | All three benchmark JSONs record `git_revision: uncommitted`. Saved arithmetic is auditable, but those fields cannot reconstruct the exact measured source. Disclosed in docs and interview guidance. |
| A07 | Automatic recovery from complete Redis data loss is overstated | Dispatcher scans unpublished rows only. Already-published deliveries lost with Redis are not automatically republished. Narrowed architecture documentation; reconciliation is still an operator responsibility. |
| A08 | Container-handler and deployment claims need limits | Handler invokes a configurable local container runtime. Default backend image does not install/configure a Docker CLI or daemon. Kept feature; documented runtime requirements and avoided claiming a complete untrusted-code sandbox. Cloud templates do not establish production readiness. |
| A09 | Verification descriptions had stale counts and scope | Updated current counts, distinguished historical live-fault results, and stated that browser cases stub the API. Tenant quotas are not tenant-specific authorization. |

## Final failure behavior

The failure policy is: stop ordinary execution after a terminal ordinary failure,
and permit only explicit compensation while the workflow remains `FAILED`.

1. Explicit terminal failure and final lease exhaustion call one transactional
   helper while holding the workflow lock. Only the first RUNNING→FAILED
   transition creates compensation.
2. BLOCKED, READY, QUEUED, and RETRY_WAIT ordinary tasks become CANCELLED.
   RUNNING ordinary tasks become CANCEL_REQUESTED, retaining current leases
   and worker capacity until a callback acknowledges cancellation or the reaper
   expires ownership.
3. Succeeded static tasks with configured compensation handlers create
   explicitly marked compensation tasks. Scheduler selection, locked rechecks,
   claims, and retries use the same role/status policy.
4. Normal callbacks after failure cannot produce new work or reduce compensation
   counts. Compensation callbacks cannot activate ordinary dependencies or fan-out.
5. On FAILED runs, `remaining_tasks` counts compensation tasks that have not
   succeeded, including failed/dead-letter compensation. A rare failure-path scan
   prioritizes correctness; normal success retains its counter update.
6. `SAGA_COMPENSATION_COMPLETED` requires a nonempty compensation set, success of
   every compensation task, and no active ordinary work. It is emitted once.
   Without compensation, no such event is fabricated. The workflow stays FAILED.

This is best-effort compensation, not transaction rollback. Running tasks may
already have performed effects. Compensation can overlap running tasks awaiting
cancellation and can execute concurrently; it is not strictly serialized in
reverse execution order. Both ordinary handlers and compensation need idempotent
external operations. Failed compensation requires operator intervention.

## Migration and compatibility

New revision: `20261231_0012_compensation_role.py`.

- Adds non-null Boolean `TaskRun.is_compensation`, default false, and a check
  requiring a handler for compensation tasks.
- Backfills using `SAGA_COMPENSATION_READY` events matched by task and workflow
  IDs. Normal fan-out is identified by its recorded creation event. Names and
  suffixes do not confer compensation privileges.
- Refuses legacy dynamic rows with missing or contradictory creation evidence;
  it does not guess, delete rows, or rewrite history. Backfill and refusal paths
  have integration coverage, as do base/upgrade/downgrade schema checks.
- Keeps existing HTTP fields/error codes and readable generated keys when they
  fit and do not collide. Generated keys are identifiers, not an API naming
  contract. UUID lease behavior is preserved.
- Only audit-owned test databases were migrated. Before using the revision on
  another database, stop application writers, back up the database, inspect old
  failed runs/dynamic-row evidence, and resolve ambiguous rows with authoritative
  records. This schema upgrade does not repair previously inconsistent failed-run
  counters or automatically cancel every old stranded row. Existing in-flight
  ordinary results are safely rejected/cancelled by the new paths, but old queued
  rows may still require reconciliation. Do not run mixed application versions.

## Verification and exact results

Backend commands ran from `backend/` using the audit Python 3.12 virtualenv.
Integration variables pointed exclusively to:

```text
RESILIO_TEST_DATABASE_URL=postgresql+asyncpg://resilio:resilio@127.0.0.1:58588/resilio_audit
RESILIO_TEST_REDIS_URL=redis://127.0.0.1:58605/0
```

These are disposable local test credentials, not user service credentials.
The containers are audit-owned, not persistent application infrastructure.

| Check | Command or method | Exact outcome |
|---|---|---|
| Baseline backend | `python -m pytest -q tests` | **148 passed**, one dependency deprecation warning, 73.89 s |
| Initial mixed regressions before repair | `python -m pytest -q tests/integration/test_saga_failure_isolation.py` at the initial 11-case version | **10 failed, 1 passed**, 16.23 s; terminal-expiry compensation passed |
| Additional regressions before repair | Same file, `-k 'stale_normal or shadowed or persisted_key'` | **4 failed, 11 deselected**, 6.36 s |
| Focused repaired regressions | Same file at the 15-case version, `--tb=short` | **15 passed**, 20.64 s |
| Final backend | `python -m pytest -q tests --tb=short` | **169 passed**, one dependency deprecation warning, 223.24 s |
| Backend formatting | `ruff format --check .` | **99 files already formatted** |
| Backend lint | `ruff check .` | **All checks passed** |
| Backend types | `mypy src tests` | **Success: no issues found in 85 source files** |
| Schema drift | Alembic `command.check(migration_config(integration_database_url()))` | **No new upgrade operations detected** |
| Frontend install | `npm ci --no-audit --no-fund` | **321 packages installed**, exit 0 |
| Frontend lint/types | `npm run lint`; `npm run typecheck` | Both exit 0 |
| Frontend components | `npm run test:run` | **7 passed in 2 files** |
| Frontend build | `npm run build` | TypeScript/Vite production build passes |
| Browser | Playwright with audit-only config, fresh random port, `reuseExistingServer: false` | **6 passed**, 13.8 s: desktop/mobile with stubbed API |
| Compose | Base, base+reliability, base+benchmark `docker compose ... config --quiet` | All three exit 0 |
| Edited documentation links | Relative local-link check | **48 checked, zero missing targets** |
| Static showcase syntax | `node --check site/app.js` | Exit 0 |
| Backend container build | `docker build -t resilio-audit-backend:20261231 backend` | Exit 0 |
| API container smoke | Built image, isolated dependencies, `/health` and `/ready` | Both **HTTP 200**; API test container removed |
| Historical benchmark verification | Recomputed sample means and interpolated pooled p95 from all three raw JSONs | All assertions pass; see evidence JSON |

Temporary lint/type errors in the added tests were corrected before the final
validation. The sole final backend warning is Starlette's deprecation notice
for its httpx-based TestClient with the installed dependencies; it is not a
failing project test. Browser output also includes nonfatal color-environment
warnings. Fresh dependency versions and logs are retained with the audit evidence.

No new full performance campaign, live seven-scenario SIGKILL/Toxiproxy campaign,
AWS deployment, Helm deployment, or live container-handler execution is claimed.
Docker-backed backend integration tests were run; process/network campaigns and
cloud validation are separate checks. Historical live-fault results remain
historical. New failure tests are deterministic PostgreSQL integration scenarios,
not new measured process-kill experiments.

## Verified benchmark context

Each version measures five worker counts (1, 2, 4, 8, 16), three repeats, and 400
independent `noop` tasks per repeat: 6,000 measured tasks per version, excluding
warmups. Worker capacity is four. Recorded Docker limits are 12 CPUs and
8,217,751,552 bytes of memory on arm64 Docker Desktop. The recorded workload and
resource settings match between baseline and optimized; source revisions are
not pinned. This is not a randomized or isolated causal optimization study.

| Campaign / two-worker subset | Measured tasks | Mean tasks/s | Pooled scheduling p95 |
|---|---:|---:|---:|
| Baseline | 1,200 | 81.098 | 4605.293 ms |
| Optimized | 1,200 | 122.417 | 459.709 ms |
| Separate final instrumented run | 1,200 | 116.192 | 577.647 ms |

The first two rows yield **50.95%** throughput increase and **90.02%** scheduling
p95 reduction. These are arithmetic checks of saved measurements, not new
measurements. They bundle batch commits, deterministic locking, quota counting,
and event allocation. Do not attribute the gain to one isolated change.

The final campaign peaks at 120.010 tasks/s at one worker and falls to 90.610 at
sixteen. Its recovery trace records 11.968 s kill-to-success and 1653.469 ms
expiry-to-reclaim with attempts ABANDONED→SUCCEEDED. A single trace is not a
recovery bound or proof against every stale result. Current heartbeat locking
and compensation changes have not been benchmarked; historical throughput must
not be presented as a measurement of this local patch.

## Public wording corrections

| Before | After |
|---|---|
| “monotonic fencing tokens” | Random UUID lease tokens; equality, assignment, and expiry protect orchestrator state. |
| “max parallel” | Largest topological level; compatibility field retained. |
| O(V+E) DAG validation | O(E + V log V) time for valid DAGs, with stated key/hash assumptions. |
| Gain “via batch-locking scheduler” | Historical combined scheduler changes, 1,200 tasks/version in the quoted subset. |
| Heartbeats without the parent workflow lock | Consistent workflow-first locking; wide workflows can serialize heartbeats. |
| “production AWS deployment stacks” | Optional deployment templates requiring separate validation. |
| Redis loss can be reconstructed automatically | Unpublished rows survive outages; already-published lost deliveries need reconciliation. |

## Simplification and remaining limitations

No substantial feature removal is recommended or performed in this pass.
Advanced features have working code and tests; the main simplification is a
shared failure transition, one explicit compensation role, and a core-first
documentation structure rather than new infrastructure.

Useful later improvements, each requiring a concrete need:

- Reduce duplicated frontend/backend validation rules; the backend remains
  authoritative and currently rejects inputs the preview may accept.
- Consider renaming `maximum_parallelism` in a future versioned API; retain its
  current numeric behavior for compatibility now.
- Define strict compensation dependencies only if a workflow requires ordered
  reversal. Priority and creation order do not guarantee it today.
- Add benchmark source snapshots or clean commit IDs and a backend dependency
  lock before making a new reproducibility claim. Do not relabel old evidence.
- Add an explicit queued-delivery reconciliation design if recovery from Redis
  data loss is required. The present outbox solves publication crash windows.

Remaining limits include external effects after lease loss, cooperative
cancellation, best-effort compensation, abandoned workerless/basic-API attempts
without a distributed lease, a transaction held across Redis publication,
workflow-row contention, legacy failed-run reconciliation, and the absence of
a production security/operations review. Shared public/internal credentials are
not per-tenant RBAC. The container handler needs an available runtime; its
cancellation and isolation guarantees are not established by mocked unit tests.

## Claims safe to make in a SWE interview

- “I built a PostgreSQL-authoritative DAG scheduler with a transactional outbox,
  Redis Streams delivery, leased worker claims, durable retries, and recovery.”
- “I tested dispatcher replay and duplicate delivery against real PostgreSQL and
  Redis, and reject stale ownership before storing task results.”
- “I reproduced a mixed saga/fan-out failure, added regression tests, and separated
  ordinary work from compensation throughout scheduling, claims, and retries.”
- “A historical local no-op workload improved from 81.098 to 122.417 tasks/s in
  the two-worker subsets after several scheduler changes; source pinning is a
  limitation and these are not production workload results.”
- “The current local suite passes 169 backend, seven component, and six browser
  cases, with browser APIs stubbed. Broader live fault tests are historical.”

Avoid claims of monotonic fencing tokens, exactly-once external effects,
guaranteed 12-second recovery, linear scaling, production readiness, proven RDS
failover, strict reverse-order sagas, a complete sandbox, automatic recovery from
all Redis data loss, or commit-pinned historical benchmarks. Do not describe AWS
templates as deployments you personally operated without corresponding evidence.

## Concepts to understand and final architecture

Be able to draw and explain:

1. DAG validation versus persisted execution dependency counts.
2. Atomic queue-state/outbox commit versus non-atomic Redis publication.
3. Duplicate transport delivery versus one current PostgreSQL claim.
4. Random lease identity, expiry, worker capacity, attempt history, and stale-owner
   rejection; external idempotency is a separate requirement.
5. Backoff and retry activation after process death or explicit failure.
6. Lock order, `SKIP LOCKED`, tenant quotas, and remaining workflow serialization.
7. Ordinary failure, cancellation acknowledgment, compensation role, and the
   difference between workflow failure and completed compensation.
8. Workload, pooling of percentiles, sample means, source provenance, and the
   difference between a benchmark observation and a guarantee.

The API stores versioned definitions and materializes runs in PostgreSQL.
Scheduler, retry scheduler, and lease reaper maintain authoritative task state.
The scheduler's outbox is published by a dispatcher into Redis Streams. Workers
consume deliveries, claim database ownership, run registered handlers, renew
leases, and report outcomes. PostgreSQL stores events, counters, attempts, quota
state, and results. The React console consumes HTTP/WebSocket read models;
metrics/logs/traces support observation. Cron, fan-out, compensation, container
execution, and deployment templates remain optional extensions of that core.

## Files and retained evidence

The changed-file inventory and validation logs are retained under
[`docs/audit/2026-12-31/`](docs/audit/2026-12-31/). The key evidence files are
`backend-validation.json`, `frontend-validation.json`, `browser-validation.json`,
`alembic-drift.json`, `benchmark-verification.json`, and the pre-fix regression
logs. No benchmark under `benchmarks/results/` changed. Editable sources and evidence accompany the review branch.

### Changed source and documentation files

- `README.md`
- `RESILIO_AUDIT_REPORT.md`
- `backend/alembic/versions/20261231_0012_compensation_role.py`
- `backend/src/resilio/db/models.py`
- `backend/src/resilio/reaper/service.py`
- `backend/src/resilio/retry_scheduler/service.py`
- `backend/src/resilio/scheduler/service.py`
- `backend/src/resilio/workflow/contracts.py`
- `backend/src/resilio/workflow/dag.py`
- `backend/src/resilio/workflow/execution.py`
- `backend/tests/integration/test_saga_failure_isolation.py`
- `backend/tests/unit/test_dag.py`
- `docs/api.md`
- `docs/architecture.md`
- `docs/decisions/0002-at-least-once-with-fencing.md`
- `docs/interview-guide.md`
- `docs/leases.md`
- `docs/performance.md`
- `docs/scaling-and-deployment.md`
- `docs/verification.md`
- `frontend/src/pages/CreateWorkflowPage.tsx`
- `frontend/src/pages/WorkflowDetailPage.tsx`
- `site/app.js`
- `site/index.html`

Validation evidence is additional to the files above.

## Final interview-defensibility review

A second source review covered scheduler eligibility/rechecks, worker delivery
acknowledgment, claim/handler boundaries, lease validation, retry locking,
compensation accounting, migration backfill/refusal, and public benchmark wording.
No further runtime change was required by this pass. The recorded local suite
remains applicable to the unchanged implementation; remote PR checks are reported
separately and must not be represented as passed before they finish.

The core supports a defensible new-grad SWE discussion. Its explanation is six
connected concepts: dependencies, atomic outbox writes, authoritative claims,
leases, retries, and recovery. Optional feature breadth increases the possible
follow-ups, so introduce the core first and qualify extensions accurately.
There is no basis to remove functioning modules merely to shorten the pitch.

Personal interview fluency cannot be established by source review. A local
preparation playbook provides code pointers, fourteen probing questions with
answers, three whiteboard exercises, and a readiness gate. The user should be
able to trace one success and two crash paths without notes before describing
this project as personally interview-ready. Memorizing feature names is insufficient.

Final follow-up checks: the static showcase builds successfully, JavaScript
syntax is valid, and headless browser simulations reach SUCCEEDED both normally
and after the scripted worker kill, with no page errors. These are illustration
checks, not new backend fault experiments. The follow-up link check resolves all
57 relative documentation links examined. Historical benchmark files remain
unchanged. A targeted scan of new audit artifacts found no private-key or
GitHub/AWS access-token patterns; this is not a comprehensive security review.
