"""Worker registry operational APIs."""

from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Request, status

from resilio.api.dependencies import require_internal_token, require_public_api_key
from resilio.db.session import Database
from resilio.worker.contracts import (
    WorkerDetailResponse,
    WorkerRegistrationRequest,
    WorkerResponse,
)
from resilio.worker.registry import WorkerRegistry

router = APIRouter(tags=["workers"])


def _registry(request: Request) -> WorkerRegistry:
    database: Database = request.app.state.database
    return WorkerRegistry(database)


@router.get(
    "/v1/workers",
    response_model=list[WorkerResponse],
    dependencies=[Depends(require_public_api_key)],
)
async def list_workers(request: Request) -> list[WorkerResponse]:
    """List registered worker capacity and execution counters."""

    return await _registry(request).list_workers()


@router.get(
    "/v1/workers/{worker_id}",
    response_model=WorkerDetailResponse,
    dependencies=[Depends(require_public_api_key)],
)
async def get_worker(worker_id: UUID, request: Request) -> WorkerDetailResponse:
    """Return a worker snapshot and its currently assigned tasks."""

    worker = await _registry(request).get_detail(worker_id)
    if worker is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail={"code": "not_found", "message": f"Worker '{worker_id}' was not found"},
        )
    return worker


@router.post(
    "/internal/workers/register",
    response_model=WorkerResponse,
    status_code=status.HTTP_201_CREATED,
    dependencies=[Depends(require_internal_token)],
)
async def register_worker(
    registration: WorkerRegistrationRequest,
    request: Request,
) -> WorkerResponse:
    """Register or reconnect a stable worker identity."""

    return await _registry(request).register(registration)
