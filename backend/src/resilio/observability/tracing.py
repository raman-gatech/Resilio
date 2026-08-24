"""OpenTelemetry setup and W3C carrier helpers for durable async hops."""

from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from typing import Any

from opentelemetry import propagate, trace
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.sdk.trace.sampling import ParentBased, TraceIdRatioBased
from opentelemetry.trace import SpanKind

_configured = False


def configure_tracing(
    *,
    service: str,
    environment: str,
    endpoint: str | None,
    sample_ratio: float,
) -> None:
    """Configure a process tracer once; exporting is optional and best-effort."""

    global _configured
    if _configured:
        return
    provider = TracerProvider(
        resource=Resource.create(
            {"service.name": service, "deployment.environment.name": environment}
        ),
        sampler=ParentBased(TraceIdRatioBased(sample_ratio)),
    )
    if endpoint:
        provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter(endpoint=endpoint)))
    trace.set_tracer_provider(provider)
    _configured = True


def capture_trace_context() -> dict[str, str]:
    """Inject the current W3C propagation fields into a serializable carrier."""

    carrier: dict[str, str] = {}
    propagate.inject(carrier)
    return carrier


@contextmanager
def start_span(
    name: str,
    *,
    carrier: Mapping[str, str] | None = None,
    kind: SpanKind = SpanKind.INTERNAL,
    attributes: Mapping[str, Any] | None = None,
) -> Iterator[trace.Span]:
    """Start a span whose parent may have crossed a durable queue boundary."""

    context = propagate.extract(dict(carrier or {})) if carrier else None
    tracer = trace.get_tracer("resilio")
    with tracer.start_as_current_span(
        name,
        context=context,
        kind=kind,
        attributes=dict(attributes or {}),
    ) as span:
        yield span


def shutdown_tracing() -> None:
    provider = trace.get_tracer_provider()
    if isinstance(provider, TracerProvider):
        provider.shutdown()
