"""Low-cardinality Prometheus metrics shared across Resilio services."""

from prometheus_client import Counter, Gauge, Histogram, Info, start_http_server

SERVICE_INFO = Info("resilio_service", "Resilio process identity")
HTTP_REQUESTS = Counter(
    "resilio_http_requests_total",
    "HTTP requests completed",
    ("method", "route", "status"),
)
HTTP_DURATION = Histogram(
    "resilio_http_request_duration_seconds",
    "HTTP request latency",
    ("method", "route"),
)
DEPENDENCY_UP = Gauge(
    "resilio_dependency_up",
    "Whether a required dependency is available",
    ("dependency",),
)
WORKFLOWS_SUBMITTED = Counter(
    "resilio_workflows_submitted_total", "Workflow runs durably submitted"
)
WORKFLOW_CANCELLATIONS = Counter(
    "resilio_workflow_cancellations_total", "Workflow cancellation requests"
)
TASKS_SCHEDULED = Counter("resilio_tasks_scheduled_total", "Tasks moved to the outbox")
OUTBOX_PUBLICATIONS = Counter(
    "resilio_outbox_publications_total",
    "Outbox publication attempts",
    ("outcome",),
)
TASKS_CLAIMED = Counter("resilio_tasks_claimed_total", "Authoritative worker claims")
TASK_COMPLETIONS = Counter(
    "resilio_task_completions_total", "Task execution outcomes", ("outcome",)
)
TASK_RETRIES = Counter("resilio_task_retries_total", "Delayed retries activated")
LEASE_EXPIRATIONS = Counter("resilio_lease_expirations_total", "Expired leases recovered")
WORKER_HEARTBEATS = Counter("resilio_worker_heartbeats_total", "Worker heartbeats committed")

_started_ports: set[int] = set()


def identify_service(*, service: str, environment: str) -> None:
    SERVICE_INFO.info({"service": service, "environment": environment})


def start_metrics_server(port: int) -> None:
    """Expose this process's default registry exactly once per port."""

    if port not in _started_ports:
        start_http_server(port)
        _started_ports.add(port)
