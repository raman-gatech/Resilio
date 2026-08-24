import json
import logging

from asgi_lifespan import LifespanManager
from httpx import ASGITransport, AsyncClient
from opentelemetry import trace
from prometheus_client import REGISTRY

from resilio.main import create_app
from resilio.observability.logging import JsonFormatter
from resilio.observability.tracing import capture_trace_context, start_span
from resilio.readiness import ReadinessResult


class ReadyDependencies:
    async def start(self) -> None:
        pass

    async def stop(self) -> None:
        pass

    async def check(self) -> ReadinessResult:
        return ReadinessResult(
            ready=True,
            dependencies={"postgresql": "up", "redis": "up"},
        )


def test_json_logs_include_correlation_and_exclude_credentials() -> None:
    formatter = JsonFormatter(service="resilio-test", environment="test")
    with start_span("test.operation"):
        record = logging.LogRecord(
            name="test",
            level=logging.INFO,
            pathname=__file__,
            lineno=1,
            msg="task_claimed",
            args=(),
            exc_info=None,
        )
        record.workflow_run_id = "workflow-1"
        record.task_run_id = "task-1"
        record.lease_token = "must-not-leak"
        payload = json.loads(formatter.format(record))

    assert payload["event"] == "task_claimed"
    assert payload["service"] == "resilio-test"
    assert payload["workflow_run_id"] == "workflow-1"
    assert len(payload["trace_id"]) == 32
    assert len(payload["span_id"]) == 16
    assert "lease_token" not in payload
    assert "must-not-leak" not in json.dumps(payload)


def test_w3c_carrier_preserves_trace_across_a_durable_hop() -> None:
    with start_span("producer") as producer:
        carrier = capture_trace_context()
        producer_trace_id = producer.get_span_context().trace_id

    assert carrier["traceparent"].startswith("00-")
    with start_span("consumer", carrier=carrier) as consumer:
        assert consumer.get_span_context().trace_id == producer_trace_id
        assert trace.get_current_span() is consumer


async def test_http_and_dependency_metrics_match_completed_requests() -> None:
    before = (
        REGISTRY.get_sample_value(
            "resilio_http_requests_total",
            {"method": "GET", "route": "/ready", "status": "200"},
        )
        or 0
    )
    application = create_app(readiness=ReadyDependencies())
    async with LifespanManager(application):
        async with AsyncClient(
            transport=ASGITransport(app=application), base_url="http://test"
        ) as client:
            response = await client.get("/ready")
            metrics = await client.get("/metrics/")

    after = (
        REGISTRY.get_sample_value(
            "resilio_http_requests_total",
            {"method": "GET", "route": "/ready", "status": "200"},
        )
        or 0
    )
    assert response.status_code == 200
    assert after - before == 1
    assert REGISTRY.get_sample_value("resilio_dependency_up", {"dependency": "postgresql"}) == 1
    assert metrics.status_code == 200
    assert "resilio_http_requests_total" in metrics.text
