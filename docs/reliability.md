# Resilio reliability campaign

The reliability campaign exercises Resilio's failure guarantees against the
live Compose stack. It controls real processes, sends API requests, uses
PostgreSQL as the assertion source, manipulates Redis traffic through
Toxiproxy, and writes a machine-readable report.

## Running the campaign

Start from a bootstrapped repository with Docker available:

```bash
make reliability
```

The command builds and starts only the core services needed by the campaign.
It creates `artifacts/reliability/latest.json`, returns a non-zero status if any
scenario fails, and restores the normal direct-to-Redis development topology.
The artifacts directory is intentionally ignored because each run must produce
fresh evidence.

Run selected scenarios during development:

```bash
.venv/bin/python -m resilio.reliability \
  --skip-build \
  --scenario worker_termination \
  --scenario redis_interruption
```

`--keep-topology` leaves queue services routed through Toxiproxy for manual
inspection. Without it, cleanup runs even after a failed assertion.

## Fault matrix

| Scenario | Injected fault | Mandatory durable proof |
|---|---|---|
| `scheduler_termination` | `SIGKILL` during an active two-task workflow | Root completion activates the child while the scheduler is absent; restart drains it with one claim/success per task |
| `dispatcher_termination` | `SIGKILL` before dispatch | Task remains `QUEUED` with zero attempts; restart publishes the outbox and completes it once |
| `worker_termination` | Worker 1 receives `SIGKILL` mid-handler | Attempt 1 becomes `ABANDONED`; Worker 2 owns attempt 2; one lease expiry and one success finish the workflow |
| `duplicate_delivery` | An extra `XADD` for the same task ID | Two messages produce one PostgreSQL claim, one handler success, and zero pending deliveries |
| `network_latency` | 750 ms downstream Redis latency with 100 ms jitter | A three-stage workflow finishes with contiguous history and exactly one claim/success per task |
| `redis_interruption` | Redis container stopped while an outbox row is pending | API readiness reports 503, task remains unclaimed, Redis restart restores readiness and completes the workflow |
| `database_contention` | Two schedulers and two dispatchers process 32 roots | Every task has one unique queue transition, one claim, one success, and contiguous event history |

## Isolation and assertions

Before and after each scenario, the runner removes network toxics, restores all
core services, scales scheduler/dispatcher back to one, waits for API
dependency readiness, and requires the Redis pending list to reach zero. This
prevents one fault from making a later scenario pass or fail accidentally.

Each successful workflow is checked for:

- the expected terminal state;
- contiguous event sequence numbers;
- exact task cardinality;
- one `TASK_CLAIMED` and one `TASK_SUCCEEDED` per normal task;
- no terminal failure event;
- scenario-specific lease, attempt, queue, readiness, or pending-message facts.

Workflow-run IDs and evidence counts are retained in the JSON report so a
failed CI run can be correlated with container logs and execution history.

## Network topology

[`reliability/compose.yaml`](../reliability/compose.yaml) is a narrow Compose
override. Dispatcher and worker Redis connections use a named TCP proxy while
the API retains direct dependency probes. The runner manages Toxiproxy through
its HTTP API and never introduces sleeps or failure branches into production
orchestration code.

The network-delay scenario uses a one-way downstream latency toxic. The Redis
interruption scenario stops the actual Redis service, which also verifies
connection loss and reconnection rather than only delayed responses.

## CI

The `reliability` GitHub Actions job runs independently from fast unit and
integration jobs, has a bounded 20-minute timeout, and uploads the JSON report
even when a scenario fails. This keeps failure injection mandatory without
slowing feedback from deterministic transaction-level tests.
