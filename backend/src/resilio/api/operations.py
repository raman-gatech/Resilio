"""Measured operational projections for the web console."""

from fastapi import APIRouter, Depends

from resilio.api.dependencies import DatabaseSession, require_public_api_key
from resilio.operations.contracts import OperationsSummaryResponse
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
