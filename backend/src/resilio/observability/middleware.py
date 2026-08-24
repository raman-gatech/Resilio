"""HTTP server tracing, request metrics, and completion logs."""

import logging
from time import perf_counter

from fastapi import Request, Response
from opentelemetry.trace import SpanKind, Status, StatusCode
from starlette.middleware.base import RequestResponseEndpoint

from resilio.observability.logging import log_event
from resilio.observability.metrics import HTTP_DURATION, HTTP_REQUESTS
from resilio.observability.tracing import capture_trace_context, start_span

logger = logging.getLogger(__name__)


async def observe_http(request: Request, call_next: RequestResponseEndpoint) -> Response:
    """Observe an HTTP request without changing its response semantics."""

    started = perf_counter()
    carrier = {key: value for key, value in request.headers.items()}
    status_code = 500
    with start_span(
        f"{request.method} {request.url.path}",
        carrier=carrier,
        kind=SpanKind.SERVER,
        attributes={
            "http.request.method": request.method,
            "url.path": request.url.path,
        },
    ) as span:
        try:
            response = await call_next(request)
            status_code = response.status_code
        except Exception as error:
            span.record_exception(error)
            span.set_status(Status(StatusCode.ERROR))
            raise
        finally:
            route = getattr(request.scope.get("route"), "path", request.url.path)
            duration = perf_counter() - started
            HTTP_REQUESTS.labels(request.method, route, str(status_code)).inc()
            HTTP_DURATION.labels(request.method, route).observe(duration)
            log_event(
                logger,
                "http_request_completed",
                method=request.method,
                route=route,
                status=status_code,
                duration_seconds=round(duration, 6),
            )
        response_trace = capture_trace_context().get("traceparent")
        if response_trace:
            response.headers["traceparent"] = response_trace
        return response
