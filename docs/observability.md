# Resilio observability

Telemetry is kept outside the correctness path. PostgreSQL remains
authoritative; metrics, trace export, and log delivery are operational signals
and may fail independently.

## Local endpoints

After `docker compose up --build -d`:

| Surface | URL | Purpose |
|---|---|---|
| API liveness | <http://localhost:8000/health> | Process-only health |
| API readiness | <http://localhost:8000/ready> | PostgreSQL and Redis probes |
| API metrics | <http://localhost:8000/metrics/> | API Prometheus registry |
| Prometheus | <http://localhost:9090> | Metrics query and target state |
| Grafana | <http://localhost:3001> | Provisioned operations dashboard |
| Jaeger | <http://localhost:16686> | Distributed trace search |

Grafana is anonymous read-only in the local Compose environment. The
provisioned `Resilio Operations` dashboard shows target health, request rate,
p95 latency, workflow throughput, and dependency health. Prometheus scrapes
the API, scheduler, dispatcher, reaper, retry scheduler, and both workers.

## Metrics contract

Metrics avoid workflow, task, tenant, and worker IDs as labels so their series
cardinality remains bounded.

| Metric | Owner | Meaning |
|---|---|---|
| `resilio_http_requests_total` | API | Completed requests by method, route template, and status |
| `resilio_http_request_duration_seconds` | API | Request latency by method and route template |
| `resilio_dependency_up` | API | PostgreSQL/Redis readiness as 0 or 1 |
| `resilio_workflows_submitted_total` | API | Durably created workflow runs |
| `resilio_workflow_cancellations_total` | API | Accepted cancellation operations |
| `resilio_tasks_scheduled_total` | Scheduler | Tasks durably moved into the outbox |
| `resilio_outbox_publications_total` | Dispatcher | Publication attempts by outcome |
| `resilio_tasks_claimed_total` | Worker | Authoritative PostgreSQL claims |
| `resilio_task_completions_total` | Worker | Success, failure, cancellation, or duplicate handling |
| `resilio_task_retries_total` | Retry scheduler | Persisted retries activated |
| `resilio_lease_expirations_total` | Reaper | Expired leases recovered |
| `resilio_worker_heartbeats_total` | Worker | Registry heartbeats committed |

Prometheus's `up` metric is the process-reachability signal for background
services. `/ready` remains the dependency-aware admission signal for the API.

## Trace propagation

Resilio uses the W3C `traceparent`/`tracestate` carrier:

```text
incoming HTTP request
  -> workflow_runs.trace_context
  -> scheduler span
  -> outbox_events.payload.trace_context
  -> dispatcher span
  -> Redis Stream fields
  -> worker execution span
```

Persisting the carrier on both the workflow and outbox boundaries preserves
causality across polling delays, process restarts, and dispatcher replay. Redis
can redeliver a carrier; PostgreSQL claim rules still determine execution
authority. `RESILIO_TRACE_SAMPLE_RATIO` controls sampling, and
`RESILIO_OTEL_EXPORTER_OTLP_ENDPOINT` enables OTLP/HTTP export. With no exporter
configured, correlation IDs still work locally and orchestration continues.

## Log schema and privacy

Application events are one JSON object per line with these base fields:

```json
{
  "timestamp": "2026-08-23T22:33:04.656064+00:00",
  "level": "INFO",
  "service": "resilio-dispatcher",
  "environment": "development",
  "event": "outbox_published",
  "trace_id": "cccccccccccccccccccccccccccccccc",
  "span_id": "ee9b7f0c34e5270b"
}
```

Workflow run, task run, delivery, worker, tenant, and attempt fields are added
when relevant. Lease tokens, passwords, secrets, and generic token fields are
denied by the logging helpers. Error events retain the exception type while
avoiding private lease material.

## Operational checks

Use Prometheus **Status > Target health** to confirm all seven targets are up.
Open the `Resilio Operations` dashboard in Grafana and select Jaeger as the
Explore data source for trace search. A caller may supply a valid `traceparent`
header to correlate one workflow from submission through worker execution.

Automated evidence lives in `backend/tests/unit/test_observability.py` and
`backend/tests/integration/test_observability.py`. The integration test proves
the same trace ID survives PostgreSQL, the outbox, and Redis rather than merely
testing in-memory parent/child spans.
