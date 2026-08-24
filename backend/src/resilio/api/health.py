"""Liveness and readiness endpoints."""

from typing import Literal

from fastapi import APIRouter, Request, status
from fastapi.responses import JSONResponse
from pydantic import BaseModel

from resilio.observability.metrics import DEPENDENCY_UP
from resilio.readiness import Readiness

router = APIRouter(tags=["operations"])


class HealthResponse(BaseModel):
    """Process liveness response."""

    status: Literal["ok"]
    service: str
    version: str


class ReadinessResponse(BaseModel):
    """Dependency readiness response."""

    status: Literal["ready", "not_ready"]
    dependencies: dict[str, str]


@router.get("/health", response_model=HealthResponse)
async def health(request: Request) -> HealthResponse:
    """Report process liveness without touching external dependencies."""

    return HealthResponse(
        status="ok",
        service=request.app.state.service_name,
        version=request.app.version,
    )


@router.get(
    "/ready",
    response_model=ReadinessResponse,
    responses={status.HTTP_503_SERVICE_UNAVAILABLE: {"model": ReadinessResponse}},
)
async def ready(request: Request) -> ReadinessResponse | JSONResponse:
    """Report whether required dependencies can serve requests."""

    readiness: Readiness = request.app.state.readiness
    result = await readiness.check()
    for dependency, dependency_status in result.dependencies.items():
        DEPENDENCY_UP.labels(dependency).set(dependency_status == "up")
    payload = ReadinessResponse(
        status="ready" if result.ready else "not_ready",
        dependencies=result.dependencies,
    )
    if result.ready:
        return payload
    return JSONResponse(
        status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
        content=payload.model_dump(),
    )
