"""Measured operational projections for the web console."""

from fastapi import APIRouter, Depends, status

from resilio.api.dependencies import DatabaseSession, require_public_api_key
from resilio.operations.contracts import (
    DemoBurstRequest,
    DemoBurstResponse,
    OperationsSummaryResponse,
)
from resilio.operations.service import OperationsService

router = APIRouter(
    prefix="/v1/operations",
    tags=["operations"],
    dependencies=[Depends(require_public_api_key)],
)


@router.get("/summary", response_model=OperationsSummaryResponse)
async def get_operations_summary(session: DatabaseSession) -> OperationsSummaryResponse:
    """Return a current database-backed control-plane summary."""

    return await OperationsService(session).summary()


@router.post(
    "/demo-burst",
    response_model=DemoBurstResponse,
    status_code=status.HTTP_201_CREATED,
)
async def trigger_demo_burst(
    session: DatabaseSession,
    payload: DemoBurstRequest | None = None,
) -> DemoBurstResponse:
    """Materialize a multi-tenant burst of realistic DAG and fan-out workflows."""

    return await OperationsService(session).trigger_demo_burst(payload or DemoBurstRequest())
