"""Shared observability primitives for every Resilio process."""

import logging as stdlib_logging

from resilio.config import Settings
from resilio.observability.logging import configure_logging, log_event
from resilio.observability.metrics import identify_service, start_metrics_server
from resilio.observability.tracing import configure_tracing, shutdown_tracing

__all__ = [
    "configure_logging",
    "configure_tracing",
    "log_event",
    "shutdown_tracing",
    "start_metrics_server",
]


def configure_process(settings: Settings, *, service: str, metrics: bool = True) -> None:
    """Apply the shared telemetry contract to a process entry point."""

    configure_logging(service=service, environment=settings.environment, level=settings.log_level)
    configure_tracing(
        service=service,
        environment=settings.environment,
        endpoint=settings.otel_exporter_otlp_endpoint,
        sample_ratio=settings.trace_sample_ratio,
    )
    identify_service(service=service, environment=settings.environment)
    log_event(stdlib_logging.getLogger("resilio"), "service_started")
    if metrics:
        start_metrics_server(settings.metrics_port)


__all__.append("configure_process")
