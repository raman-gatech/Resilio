"""Public workflow-definition and execution APIs."""

from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, Header, HTTPException, Query, status

from resilio.api.dependencies import (
    ApplicationSettings,
    DatabaseSession,
    require_internal_token,
    require_public_api_key,
)
from resilio.observability.metrics import (
    WORKFLOW_CANCELLATIONS,
    WORKFLOWS_SUBMITTED,
)
from resilio.observability.tracing import capture_trace_context
from resilio.workflow.contracts import (
    DeadLetterTaskResponse,
    ExecutionEventResponse,
    TaskAttemptResponse,
    TaskRunResponse,
    TenantQuotaResponse,
    TenantQuotaUpdate,
    WorkflowDefinitionCreate,
    WorkflowDefinitionResponse,
    WorkflowDefinitionSummaryResponse,
    WorkflowRunCreate,
    WorkflowRunResponse,
    WorkflowRunSummaryResponse,
    WorkflowScheduleCreate,
    WorkflowScheduleResponse,
)
from resilio.workflow.cron import CronValidationError
from resilio.workflow.dag import DagValidationError
from resilio.workflow.errors import (
    DeadLetterRetryConflictError,
    IdempotencyConflictError,
    SubmissionOverloadedError,
    TaskRunNotFoundError,
    WorkflowCancellationConflictError,
    WorkflowDefinitionNotFoundError,
    WorkflowRunNotFoundError,
    WorkflowScheduleConflictError,
    WorkflowScheduleNotFoundError,
)
from resilio.workflow.service import WorkflowService

router = APIRouter(
    prefix="/v1",
    tags=["workflows"],
    dependencies=[Depends(require_public_api_key)],
)
internal_router = APIRouter(
    prefix="/internal",
    tags=["workflows"],
    dependencies=[Depends(require_internal_token)],
)
IdempotencyKey = Annotated[
    str | None,
    Header(alias="Idempotency-Key", min_length=1, max_length=255),
]


def _configured_service(
    session: DatabaseSession,
    settings: ApplicationSettings,
) -> WorkflowService:
    return WorkflowService(
        session,
        global_active_task_limit=settings.global_active_task_limit,
        default_tenant_max_running_tasks=settings.default_tenant_max_running_tasks,
        default_tenant_max_queued_tasks=settings.default_tenant_max_queued_tasks,
    )


def _not_found(error: LookupError) -> HTTPException:
    return HTTPException(
        status_code=status.HTTP_404_NOT_FOUND,
        detail={"code": "not_found", "message": str(error)},
    )


@router.post(
    "/workflow-definitions",
    response_model=WorkflowDefinitionResponse,
    status_code=status.HTTP_201_CREATED,
)
async def create_workflow_definition(
    request: WorkflowDefinitionCreate,
    session: DatabaseSession,
) -> WorkflowDefinitionResponse:
    """Validate a DAG and persist a new immutable version."""

    try:
        return await WorkflowService(session).create_definition(request)
    except DagValidationError as error:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail={"code": error.code, "message": error.message, "details": error.details},
        ) from error


@router.get(
    "/workflow-definitions",
    response_model=list[WorkflowDefinitionSummaryResponse],
)
async def list_workflow_definitions(
    session: DatabaseSession,
    limit: int = Query(default=100, ge=1, le=500),
) -> list[WorkflowDefinitionSummaryResponse]:
    """List recent immutable workflow definitions."""

    return await WorkflowService(session).list_definitions(limit=limit)


@router.get(
    "/workflow-definitions/{definition_id}",
    response_model=WorkflowDefinitionResponse,
)
async def get_workflow_definition(
    definition_id: UUID,
    session: DatabaseSession,
) -> WorkflowDefinitionResponse:
    """Fetch one exact workflow-definition version."""

    try:
        return await WorkflowService(session).get_definition(definition_id)
    except WorkflowDefinitionNotFoundError as error:
        raise _not_found(error) from error


@router.post(
    "/workflow-runs",
    response_model=WorkflowRunResponse,
    status_code=status.HTTP_201_CREATED,
)
async def start_workflow_run(
    request: WorkflowRunCreate,
    session: DatabaseSession,
    settings: ApplicationSettings,
    idempotency_key: IdempotencyKey = None,
) -> WorkflowRunResponse:
    """Atomically persist a workflow execution and all task runs."""

    try:
        response = await _configured_service(session, settings).start_run(
            request,
            idempotency_key=idempotency_key,
            trace_context=capture_trace_context(),
        )
        WORKFLOWS_SUBMITTED.inc()
        return response
    except WorkflowDefinitionNotFoundError as error:
        raise _not_found(error) from error
    except IdempotencyConflictError as error:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail={"code": "idempotency_conflict", "message": str(error)},
        ) from error
    except SubmissionOverloadedError as error:
        raise HTTPException(
            status_code=status.HTTP_429_TOO_MANY_REQUESTS,
            detail={"code": "submission_overloaded", "message": str(error)},
            headers={"Retry-After": "1"},
        ) from error


@router.get("/workflow-runs/{workflow_run_id}", response_model=WorkflowRunResponse)
async def get_workflow_run(
    workflow_run_id: UUID,
    session: DatabaseSession,
) -> WorkflowRunResponse:
    """Fetch the current workflow-run state."""

    try:
        return await WorkflowService(session).get_run(workflow_run_id)
    except WorkflowRunNotFoundError as error:
        raise _not_found(error) from error


@router.get("/workflow-runs", response_model=list[WorkflowRunSummaryResponse])
async def list_workflow_runs(
    session: DatabaseSession,
    limit: int = Query(default=100, ge=1, le=500),
    workflow_status: str | None = Query(default=None, alias="status"),
    tenant_id: UUID | None = None,
) -> list[WorkflowRunSummaryResponse]:
    """List recent workflow executions for the operations console."""

    from resilio.db.models import WorkflowStatus

    parsed_status: WorkflowStatus | None = None
    if workflow_status is not None:
        try:
            parsed_status = WorkflowStatus(workflow_status)
        except ValueError as error:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                detail={"code": "invalid_status", "message": str(error)},
            ) from error
    return await WorkflowService(session).list_runs(
        limit=limit,
        status=parsed_status,
        tenant_id=tenant_id,
    )


@router.post(
    "/workflow-runs/{workflow_run_id}/cancel",
    response_model=WorkflowRunResponse,
)
async def cancel_workflow_run(
    workflow_run_id: UUID,
    session: DatabaseSession,
) -> WorkflowRunResponse:
    """Durably request cancellation for an active workflow."""

    try:
        response = await WorkflowService(session).cancel_run(workflow_run_id)
        WORKFLOW_CANCELLATIONS.inc()
        return response
    except WorkflowRunNotFoundError as error:
        raise _not_found(error) from error
    except WorkflowCancellationConflictError as error:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail={"code": "workflow_terminal", "message": str(error)},
        ) from error


@router.get(
    "/workflow-runs/{workflow_run_id}/tasks",
    response_model=list[TaskRunResponse],
)
async def list_workflow_tasks(
    workflow_run_id: UUID,
    session: DatabaseSession,
) -> list[TaskRunResponse]:
    """Fetch every task-run snapshot for a workflow execution."""

    try:
        return await WorkflowService(session).list_task_runs(workflow_run_id)
    except WorkflowRunNotFoundError as error:
        raise _not_found(error) from error


@router.get(
    "/workflow-runs/{workflow_run_id}/events",
    response_model=list[ExecutionEventResponse],
)
async def list_workflow_events(
    workflow_run_id: UUID,
    session: DatabaseSession,
) -> list[ExecutionEventResponse]:
    """Fetch append-only execution history for a workflow run."""

    try:
        return await WorkflowService(session).list_events(workflow_run_id)
    except WorkflowRunNotFoundError as error:
        raise _not_found(error) from error


@router.get(
    "/task-runs/{task_run_id}/attempts",
    response_model=list[TaskAttemptResponse],
)
async def list_task_attempts(
    task_run_id: UUID,
    session: DatabaseSession,
) -> list[TaskAttemptResponse]:
    """Fetch durable attempt history for one task run."""

    try:
        return await WorkflowService(session).list_task_attempts(task_run_id)
    except TaskRunNotFoundError as error:
        raise _not_found(error) from error


@router.get("/dead-letter-tasks", response_model=list[DeadLetterTaskResponse])
async def list_dead_letter_tasks(session: DatabaseSession) -> list[DeadLetterTaskResponse]:
    """Fetch exhausted tasks awaiting operational review."""

    return await WorkflowService(session).list_dead_letter_tasks()


@router.post(
    "/dead-letter-tasks/{task_run_id}/retry",
    response_model=WorkflowRunResponse,
    status_code=status.HTTP_201_CREATED,
)
async def retry_dead_letter_task(
    task_run_id: UUID,
    session: DatabaseSession,
    settings: ApplicationSettings,
) -> WorkflowRunResponse:
    """Replay a dead-letter task's source workflow as a new immutable run."""

    try:
        response = await _configured_service(session, settings).retry_dead_letter_task(
            task_run_id,
            trace_context=capture_trace_context(),
        )
        WORKFLOWS_SUBMITTED.inc()
        return response
    except TaskRunNotFoundError as error:
        raise _not_found(error) from error
    except DeadLetterRetryConflictError as error:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail={"code": "task_not_dead_lettered", "message": str(error)},
        ) from error
    except SubmissionOverloadedError as error:
        raise HTTPException(
            status_code=status.HTTP_429_TOO_MANY_REQUESTS,
            detail={"code": "submission_overloaded", "message": str(error)},
            headers={"Retry-After": "1"},
        ) from error


@router.post(
    "/workflow-schedules",
    response_model=WorkflowScheduleResponse,
    status_code=status.HTTP_201_CREATED,
)
async def create_workflow_schedule(
    request: WorkflowScheduleCreate,
    session: DatabaseSession,
    settings: ApplicationSettings,
) -> WorkflowScheduleResponse:
    """Create a recurring cron schedule for a workflow definition."""

    try:
        return await _configured_service(session, settings).create_schedule(request)
    except WorkflowDefinitionNotFoundError as error:
        raise _not_found(error) from error
    except CronValidationError as error:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail={"code": "invalid_cron", "message": str(error)},
        ) from error
    except WorkflowScheduleConflictError as error:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail={"code": "schedule_conflict", "message": str(error)},
        ) from error


@router.get(
    "/workflow-schedules",
    response_model=list[WorkflowScheduleResponse],
)
async def list_workflow_schedules(
    session: DatabaseSession,
    limit: int = Query(default=100, ge=1, le=500),
    tenant_id: UUID | None = None,
) -> list[WorkflowScheduleResponse]:
    """List recurring cron schedules."""

    return await WorkflowService(session).list_schedules(limit=limit, tenant_id=tenant_id)


@router.delete(
    "/workflow-schedules/{schedule_id}",
    status_code=status.HTTP_204_NO_CONTENT,
)
async def delete_workflow_schedule(
    schedule_id: UUID,
    session: DatabaseSession,
) -> None:
    """Delete a recurring cron schedule."""

    try:
        await WorkflowService(session).delete_schedule(schedule_id)
    except WorkflowScheduleNotFoundError as error:
        raise _not_found(error) from error


@internal_router.put(
    "/tenant-quotas/{tenant_id}",
    response_model=TenantQuotaResponse,
)
async def upsert_tenant_quota(
    tenant_id: UUID,
    request: TenantQuotaUpdate,
    session: DatabaseSession,
    settings: ApplicationSettings,
) -> TenantQuotaResponse:
    """Create or replace internal tenant scheduling limits."""

    return await _configured_service(session, settings).upsert_tenant_quota(
        tenant_id,
        request,
    )


@internal_router.get(
    "/tenant-quotas/{tenant_id}",
    response_model=TenantQuotaResponse,
)
async def get_tenant_quota(
    tenant_id: UUID,
    session: DatabaseSession,
    settings: ApplicationSettings,
) -> TenantQuotaResponse:
    """Fetch internal tenant scheduling limits."""

    return await _configured_service(session, settings).get_tenant_quota(tenant_id)
