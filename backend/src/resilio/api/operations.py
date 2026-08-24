"""Measured operational projections for the web console."""

from fastapi import APIRouter

from resilio.api.dependencies import DatabaseSession
from resilio.operations.contracts import OperationsSummaryResponse
from resilio.operations.service import OperationsService

router = APIRouter(prefix="/v1/operations", tags=["operations"])


@router.get("/summary", response_model=OperationsSummaryResponse)
async def get_operations_summary(session: DatabaseSession) -> OperationsSummaryResponse:
    """Return a current database-backed control-plane summary."""

    return await OperationsService(session).summary()
