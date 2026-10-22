# Performance engineering and benchmark report

The benchmark harness starts an isolated Compose worker topology, creates a
wide workflow of independent `noop` tasks, warms the system, runs three samples
at each worker count, injects one worker `SIGKILL`, and restores the normal
two-worker topology on exit.

## Reproduce the campaign

From the repository root:

```bash
make benchmark
```

The equivalent configurable command is:

```bash
.venv/bin/python -m resilio.benchmark \
  --workers 1 2 4 8 16 \
  --task-count 400 \
  --repeats 3 \
  --warmup-tasks 16 \
  --output benchmarks/results/latest.json
```

The runner validates Compose, builds the current source, waits for readiness,
uses a dedicated scalable worker service with capacity four, and records its
Docker and host environment. It fails if a workflow has incomplete durable
timing events, a negative queue history, an invalid terminal result, or an
unfenced recovery history.

Each measured task is paired from `TASK_READY`, `TASK_QUEUED`, `TASK_CLAIMED`,
and `TASK_SUCCEEDED` events. The raw JSON retains scheduling, queue, execution,
and end-to-end samples; p50, p95, and p99 are calculated with linear
interpolation. Queue depth is reconstructed from durable queue/claim events.
Docker's live stats stream records PostgreSQL CPU, Redis CPU, per-container
worker CPU, and worker memory during every sample.

## Final measured matrix

The final instrumented campaign processed 6,000 measured tasks on Docker
Desktop running on the machine described in the raw report.

| Workers | Mean tasks/s | Workflows/s | Scheduling p95 | Queue p95 | End-to-end p95 |
|---:|---:|---:|---:|---:|---:|
| 1 | 120.010 | 0.300 | 421.041 ms | 2849.582 ms | 3193.577 ms |
| 2 | 116.192 | 0.290 | 577.647 ms | 2834.451 ms | 3319.612 ms |
| 4 | 114.988 | 0.287 | 424.413 ms | 2964.495 ms | 3326.800 ms |
| 8 | 97.665 | 0.244 | 483.710 ms | 3228.639 ms | 3729.159 ms |
| 16 | 90.610 | 0.227 | 516.150 ms | 3663.056 ms | 4320.735 ms |

The complete table, resource samples, percentiles, run IDs, raw per-task
latencies, and queue series are in
[`final-20260823.json`](../benchmarks/results/final-20260823.json). Compact
versions are available as
[`CSV`](../benchmarks/results/final-20260823.csv) and
[`Markdown`](../benchmarks/results/final-20260823.md).

Generated measurements are visualized as:

- [workers vs throughput](../benchmarks/results/final-20260823-throughput.svg);
- [workers vs p95 latency](../benchmarks/results/final-20260823-latency.svg);
- [queue depth over time](../benchmarks/results/final-20260823-queue-depth.svg);
- [worker failure recovery](../benchmarks/results/final-20260823-recovery.svg).

## Bottleneck and optimization

The unoptimized baseline performed a separate PostgreSQL transaction and event
sequence allocation for every scheduler candidate. At two workers it delivered
81.098 tasks/s with 4605.293 ms scheduling p95. The scheduler was changed to
lock workflow, task, and quota rows in deterministic order, calculate tenant
queue counts once, allocate event sequences from the locked workflow rows, and
commit the bounded candidate batch once.

With otherwise identical pre/post instrumentation, the two-worker result rose
to 122.417 tasks/s, a 50.95% increase, while scheduling p95 fell to 459.709 ms,
a 90.02% reduction. At one worker, scheduling p95 fell from 4093.193 ms to
572.187 ms. The raw comparison is retained in
[`baseline-20260823.json`](../benchmarks/results/baseline-20260823.json) and
[`optimized-20260823.json`](../benchmarks/results/optimized-20260823.json).

The next saturation boundary is not worker compute or Redis. In the final run,
mean Redis CPU stayed below 1.6%, mean CPU per worker fell from 42.322% at one
container to 4.298% at sixteen, and throughput stopped improving. PostgreSQL CPU
rose from 17.589% to 41.338%, queue p95 dominated end-to-end latency, and the
single wide workflow requires every task completion to lock its workflow row
for ordered event allocation and terminal-state determination. That
workflow-level serialization is the first remaining bottleneck.

To mitigate completion and heartbeat contention on wide workflows, `workflow_runs`
persists a non-negative `remaining_tasks` counter decremented atomically on task
success (`UPDATE workflow_runs SET remaining_tasks = remaining_tasks - 1 ... RETURNING remaining_tasks`),
eliminating full `COUNT(*)` scans of `task_runs` on every completion, and worker
lease heartbeats validate ownership without taking an exclusive `FOR UPDATE`
lock on the parent `workflow_runs` row.

## Failure recovery result

The harness starts a six-second task, kills its owning worker with `SIGKILL`,
restarts the worker service, and waits for durable success. The final run
measured 11.968 seconds from kill to workflow success and 1653.469 ms from
`TASK_LEASE_EXPIRED` to the replacement claim. Attempt history was exactly
`ABANDONED -> SUCCEEDED`, proving the old lease could not commit after recovery.

These results are local-machine measurements, not universal capacity promises.
Comparisons are meaningful only when workload, configuration, environment, and
instrumentation are held constant.

## Validation evidence

The reference validation run passed 74 backend unit/property tests, 52 integration
tests against real PostgreSQL and Redis, six Vitest tests, and six Playwright
desktop/mobile journeys. Ruff formatting and lint, strict mypy, Alembic drift
detection, the production frontend build, base/reliability/benchmark Compose
validation, and CI YAML parsing were clean. The post-optimization reliability
campaign passed all seven process, duplicate-delivery, network, interruption,
and contention scenarios in 87.325 seconds. Cleanup left no benchmark worker or
Toxiproxy process running, restored direct Redis connections, and returned all
seven Prometheus targets to `up`.
