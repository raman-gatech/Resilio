"""Transactional workflow-definition and execution lifecycle operations."""

import hashlib
import json
from datetime import UTC, datetime
from typing import Any
from uuid import UUID

from sqlalchemy import func, select, text
from sqlalchemy.ext.asyncio import AsyncSession

from resilio.db.models import (
    ExecutionEvent,
    SubmissionIdempotency,
    TaskAttempt,
    TaskDefinition,
    TaskDependency,
    TaskRun,
    TaskStatus,
    TenantQuota,
    WorkflowDefinition,
    WorkflowRun,
    WorkflowSchedule,
    WorkflowStatus,
)
from resilio.workflow.contracts import (
    DagAnalysisResponse,
    DeadLetterTaskResponse,
    ExecutionEventResponse,
    TaskAttemptResponse,
    TaskDefinitionCreate,
    TaskDefinitionResponse,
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
from resilio.workflow.cron import parse_cron
from resilio.workflow.dag import DagAnalysis, DagTask, validate_dag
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
from resilio.workflow.events import append_execution_event
from resilio.workflow.state_machine import transition_task, transition_workflow


class WorkflowService:
    """Persist definitions and runs with explicit transaction boundaries."""

    def __init__(
        self,
        session: AsyncSession,
        *,
        global_active_task_limit: int = 100_000,
        default_tenant_max_running_tasks: int = 100,
        default_tenant_max_queued_tasks: int = 1_000,
    ) -> None:
        self._session = session
        self._global_active_task_limit = global_active_task_limit
        self._default_tenant_max_running_tasks = default_tenant_max_running_tasks
        self._default_tenant_max_queued_tasks = default_tenant_max_queued_tasks

    async def create_definition(
        self, request: WorkflowDefinitionCreate
    ) -> WorkflowDefinitionResponse:
        """Validate and atomically persist a new workflow-definition version."""

        analysis = validate_dag(
            [
                DagTask(key=task.task_key, dependencies=tuple(task.depends_on))
                for task in request.tasks
            ]
        )

        async with self._session.begin():
            await self._session.execute(
                text("SELECT pg_advisory_xact_lock(hashtextextended(:name, 0))"),
                {"name": request.name},
            )
            current_version = await self._session.scalar(
                select(func.max(WorkflowDefinition.version)).where(
                    WorkflowDefinition.name == request.name
                )
            )
            definition = WorkflowDefinition(
                name=request.name,
                version=(current_version or 0) + 1,
                description=request.description,
            )
            self._session.add(definition)
            await self._session.flush()

            for task in request.tasks:
                self._session.add(
                    TaskDefinition(
                        workflow_definition_id=definition.id,
                        task_key=task.task_key,
                        handler=task.handler,
                        compensation_handler=task.compensation_handler,
                        timeout_seconds=task.timeout_seconds,
                        max_attempts=task.max_attempts,
                        retry_base_seconds=task.retry_base_seconds,
                        retry_max_seconds=task.retry_max_seconds,
                        retry_jitter_ratio=task.retry_jitter_ratio,
                        priority=task.priority,
                        configuration=task.configuration,
                    )
                )
            await self._session.flush()

            for task in request.tasks:
                for dependency in task.depends_on:
                    self._session.add(
                        TaskDependency(
                            workflow_definition_id=definition.id,
                            parent_task_key=dependency,
                            child_task_key=task.task_key,
                        )
                    )
            await self._session.flush()
            await self._session.refresh(definition)

        return self._definition_response(definition, request, analysis)

    async def get_definition(self, definition_id: UUID) -> WorkflowDefinitionResponse:
        """Return a fully reconstructed workflow definition."""

        definition = await self._session.get(WorkflowDefinition, definition_id)
        if definition is None:
            raise WorkflowDefinitionNotFoundError(definition_id)

        task_rows = list(
            (
                await self._session.scalars(
                    select(TaskDefinition)
                    .where(TaskDefinition.workflow_definition_id == definition_id)
                    .order_by(TaskDefinition.task_key)
                )
            ).all()
        )
        dependency_rows = list(
            (
                await self._session.scalars(
                    select(TaskDependency).where(
                        TaskDependency.workflow_definition_id == definition_id
                    )
                )
            ).all()
        )
        dependencies: dict[str, list[str]] = {task.task_key: [] for task in task_rows}
        for dependency in dependency_rows:
            dependencies[dependency.child_task_key].append(dependency.parent_task_key)

        request = WorkflowDefinitionCreate(
            name=definition.name,
            description=definition.description,
            tasks=[
                TaskDefinitionCreate(
                    task_key=task.task_key,
                    handler=task.handler,
                    compensation_handler=task.compensation_handler,
                    depends_on=sorted(dependencies[task.task_key]),
                    timeout_seconds=task.timeout_seconds,
                    max_attempts=task.max_attempts,
                    retry_base_seconds=task.retry_base_seconds,
                    retry_max_seconds=task.retry_max_seconds,
                    retry_jitter_ratio=task.retry_jitter_ratio,
                    priority=task.priority,
                    configuration=task.configuration,
                )
                for task in task_rows
            ],
        )
        analysis = validate_dag(
            [
                DagTask(key=task.task_key, dependencies=tuple(task.depends_on))
                for task in request.tasks
            ]
        )
        return self._definition_response(definition, request, analysis)

    async def list_definitions(
        self, *, limit: int = 100
    ) -> list[WorkflowDefinitionSummaryResponse]:
        """Return newest immutable definitions with their task counts."""

        rows = (
            await self._session.execute(
                select(
                    WorkflowDefinition,
                    func.count(TaskDefinition.id).label("task_count"),
                )
                .outerjoin(
                    TaskDefinition,
                    TaskDefinition.workflow_definition_id == WorkflowDefinition.id,
                )
                .group_by(WorkflowDefinition.id)
                .order_by(WorkflowDefinition.created_at.desc(), WorkflowDefinition.id)
                .limit(limit)
            )
        ).all()
        return [
            WorkflowDefinitionSummaryResponse(
                id=definition.id,
                name=definition.name,
                version=definition.version,
                description=definition.description,
                task_count=task_count,
                created_at=definition.created_at,
            )
            for definition, task_count in rows
        ]

    async def start_run(
        self,
        request: WorkflowRunCreate,
        *,
        idempotency_key: str | None = None,
        trace_context: dict[str, str] | None = None,
    ) -> WorkflowRunResponse:
        """Atomically create a workflow run, every task run, and initial events."""

        now = datetime.now(UTC)
        request_hash = self._submission_hash(request)
        async with self._session.begin():
            if idempotency_key is not None:
                await self._session.execute(
                    text("SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))"),
                    {"key": f"submission:{request.tenant_id}:{idempotency_key}"},
                )
                existing = await self._session.get(
                    SubmissionIdempotency,
                    (request.tenant_id, idempotency_key),
                )
                if existing is not None:
                    if existing.request_hash != request_hash:
                        raise IdempotencyConflictError(
                            "Idempotency-Key was already used for a different request"
                        )
                    workflow_run = await self._session.get(
                        WorkflowRun,
                        existing.workflow_run_id,
                    )
                    if workflow_run is None:
                        raise RuntimeError("Idempotency record references a missing workflow")
                    return self._run_response(workflow_run)

            await self._session.execute(
                text("SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))"),
                {"key": "resilio:global-submission-admission"},
            )
            definition_task_count = await self._session.scalar(
                select(func.count())
                .select_from(TaskDefinition)
                .where(TaskDefinition.workflow_definition_id == request.workflow_definition_id)
            )
            if not definition_task_count:
                raise WorkflowDefinitionNotFoundError(request.workflow_definition_id)
            active_task_count = await self._session.scalar(
                select(func.count())
                .select_from(TaskRun)
                .where(
                    TaskRun.status.not_in(
                        [
                            TaskStatus.SUCCEEDED,
                            TaskStatus.FAILED,
                            TaskStatus.DEAD_LETTER,
                            TaskStatus.CANCELLED,
                        ]
                    )
                )
            )
            if (active_task_count or 0) + definition_task_count > self._global_active_task_limit:
                raise SubmissionOverloadedError(
                    "Global active-task limit would be exceeded; retry later"
                )
            await self._ensure_tenant_quota(request.tenant_id)
            workflow_run = await self._materialize_run(
                request, now=now, trace_context=trace_context
            )
            if idempotency_key is not None:
                self._session.add(
                    SubmissionIdempotency(
                        tenant_id=request.tenant_id,
                        idempotency_key=idempotency_key,
                        request_hash=request_hash,
                        workflow_run_id=workflow_run.id,
                    )
                )
                await self._session.flush()

        return self._run_response(workflow_run)

    async def upsert_tenant_quota(
        self,
        tenant_id: UUID,
        request: TenantQuotaUpdate,
    ) -> TenantQuotaResponse:
        """Create or replace administrative scheduling limits for a tenant."""

        async with self._session.begin():
            await self._session.execute(
                text("SELECT pg_advisory_xact_lock(hashtextextended(:tenant, 0))"),
                {"tenant": f"tenant-quota:{tenant_id}"},
            )
            quota = await self._session.get(TenantQuota, tenant_id, with_for_update=True)
            if quota is None:
                quota = TenantQuota(
                    tenant_id=tenant_id,
                    max_running_tasks=request.max_running_tasks,
                    max_queued_tasks=request.max_queued_tasks,
                )
                self._session.add(quota)
            else:
                quota.max_running_tasks = request.max_running_tasks
                quota.max_queued_tasks = request.max_queued_tasks
            await self._session.flush()
            await self._session.refresh(quota)
        return self._quota_response(quota)

    async def get_tenant_quota(self, tenant_id: UUID) -> TenantQuotaResponse:
        """Return persisted limits, creating defaults when absent."""

        async with self._session.begin():
            quota = await self._ensure_tenant_quota(tenant_id)
            await self._session.flush()
            await self._session.refresh(quota)
        return self._quota_response(quota)

    async def _ensure_tenant_quota(self, tenant_id: UUID) -> TenantQuota:
        await self._session.execute(
            text("SELECT pg_advisory_xact_lock(hashtextextended(:tenant, 0))"),
            {"tenant": f"tenant-quota:{tenant_id}"},
        )
        quota = await self._session.get(TenantQuota, tenant_id, with_for_update=True)
        if quota is None:
            quota = TenantQuota(
                tenant_id=tenant_id,
                max_running_tasks=self._default_tenant_max_running_tasks,
                max_queued_tasks=self._default_tenant_max_queued_tasks,
            )
            self._session.add(quota)
            await self._session.flush()
        return quota

    @staticmethod
    def _submission_hash(request: WorkflowRunCreate) -> str:
        payload = json.dumps(
            request.model_dump(mode="json"),
            sort_keys=True,
            separators=(",", ":"),
        )
        return hashlib.sha256(payload.encode()).hexdigest()

    async def retry_dead_letter_task(
        self,
        task_run_id: UUID,
        *,
        trace_context: dict[str, str] | None = None,
    ) -> WorkflowRunResponse:
        """Replay a dead-letter task's immutable workflow as a fresh run."""

        now = datetime.now(UTC)
        async with self._session.begin():
            identity = (
                await self._session.execute(
                    select(TaskRun.workflow_run_id).where(TaskRun.id == task_run_id)
                )
            ).one_or_none()
            if identity is None:
                raise TaskRunNotFoundError(task_run_id)
            source_workflow = await self._session.get(
                WorkflowRun,
                identity.workflow_run_id,
                with_for_update=True,
            )
            if source_workflow is None:
                raise WorkflowRunNotFoundError(identity.workflow_run_id)
            source_task = await self._session.get(TaskRun, task_run_id, with_for_update=True)
            if source_task is None:
                raise TaskRunNotFoundError(task_run_id)
            if source_task.status != TaskStatus.DEAD_LETTER:
                raise DeadLetterRetryConflictError(task_run_id)

            await self._session.execute(
                text("SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))"),
                {"key": "resilio:global-submission-admission"},
            )
            definition_task_count = await self._session.scalar(
                select(func.count())
                .select_from(TaskDefinition)
                .where(
                    TaskDefinition.workflow_definition_id == source_workflow.workflow_definition_id
                )
            )
            active_task_count = await self._session.scalar(
                select(func.count())
                .select_from(TaskRun)
                .where(
                    TaskRun.status.not_in(
                        [
                            TaskStatus.SUCCEEDED,
                            TaskStatus.FAILED,
                            TaskStatus.DEAD_LETTER,
                            TaskStatus.CANCELLED,
                        ]
                    )
                )
            )
            if (active_task_count or 0) + (
                definition_task_count or 0
            ) > self._global_active_task_limit:
                raise SubmissionOverloadedError(
                    "Global active-task limit would be exceeded; retry later"
                )
            await self._ensure_tenant_quota(source_workflow.tenant_id)

            replay = await self._materialize_run(
                WorkflowRunCreate(
                    workflow_definition_id=source_workflow.workflow_definition_id,
                    tenant_id=source_workflow.tenant_id,
                    input=source_workflow.input_data.copy(),
                ),
                now=now,
                replay_of_task_run_id=source_task.id,
                trace_context=trace_context,
            )
            await append_execution_event(
                self._session,
                workflow_run_id=source_workflow.id,
                task_run_id=source_task.id,
                event_type="DEAD_LETTER_REPLAY_STARTED",
                metadata={"replay_workflow_run_id": str(replay.id)},
            )

        return self._run_response(replay)

    async def _materialize_run(
        self,
        request: WorkflowRunCreate,
        *,
        now: datetime,
        replay_of_task_run_id: UUID | None = None,
        trace_context: dict[str, str] | None = None,
    ) -> WorkflowRun:
        definition = await self._session.get(
            WorkflowDefinition,
            request.workflow_definition_id,
        )
        if definition is None:
            raise WorkflowDefinitionNotFoundError(request.workflow_definition_id)

        task_definitions = list(
            (
                await self._session.scalars(
                    select(TaskDefinition).where(
                        TaskDefinition.workflow_definition_id == definition.id
                    )
                )
            ).all()
        )
        dependency_counts = dict.fromkeys(
            (task.task_key for task in task_definitions),
            0,
        )
        for child_key, count in (
            await self._session.execute(
                select(
                    TaskDependency.child_task_key,
                    func.count(TaskDependency.parent_task_key),
                )
                .where(TaskDependency.workflow_definition_id == definition.id)
                .group_by(TaskDependency.child_task_key)
            )
        ).all():
            dependency_counts[child_key] = count

        workflow_run = WorkflowRun(
            workflow_definition_id=definition.id,
            definition_version=definition.version,
            tenant_id=request.tenant_id,
            status=WorkflowStatus.RUNNING,
            remaining_tasks=len(task_definitions),
            input_data=request.input,
            trace_context=trace_context or {},
            started_at=now,
        )
        self._session.add(workflow_run)
        await self._session.flush()

        task_runs: list[TaskRun] = []
        for task_definition in task_definitions:
            remaining = dependency_counts[task_definition.task_key]
            task_run = TaskRun(
                workflow_run_id=workflow_run.id,
                task_definition_id=task_definition.id,
                task_key=task_definition.task_key,
                status=TaskStatus.READY if remaining == 0 else TaskStatus.BLOCKED,
                priority=task_definition.priority,
                remaining_dependencies=remaining,
                attempt_count=0,
                max_attempts=task_definition.max_attempts,
                input_data=request.input.copy(),
            )
            self._session.add(task_run)
            task_runs.append(task_run)
        await self._session.flush()

        started_metadata: dict[str, Any] = {
            "workflow_definition_id": str(definition.id),
            "definition_version": definition.version,
        }
        if replay_of_task_run_id is not None:
            started_metadata["replay_of_task_run_id"] = str(replay_of_task_run_id)
        self._session.add(
            ExecutionEvent(
                workflow_run_id=workflow_run.id,
                sequence=0,
                event_type="WORKFLOW_STARTED",
                metadata_=started_metadata,
                timestamp=now,
            )
        )
        ready_task_runs = sorted(
            (task_run for task_run in task_runs if task_run.status == TaskStatus.READY),
            key=lambda candidate: candidate.task_key,
        )
        workflow_run.next_event_sequence = len(ready_task_runs) + 1
        for sequence, task_run in enumerate(ready_task_runs, start=1):
            self._session.add(
                ExecutionEvent(
                    workflow_run_id=workflow_run.id,
                    task_run_id=task_run.id,
                    sequence=sequence,
                    event_type="TASK_READY",
                    metadata_={"task_key": task_run.task_key},
                    timestamp=now,
                )
            )
        await self._session.flush()
        await self._session.refresh(workflow_run)
        return workflow_run

    async def get_run(self, workflow_run_id: UUID) -> WorkflowRunResponse:
        """Return the current workflow-run state."""

        workflow_run = await self._session.get(WorkflowRun, workflow_run_id)
        if workflow_run is None:
            raise WorkflowRunNotFoundError(workflow_run_id)
        return self._run_response(workflow_run)

    async def list_runs(
        self,
        *,
        limit: int = 100,
        status: WorkflowStatus | None = None,
        tenant_id: UUID | None = None,
    ) -> list[WorkflowRunSummaryResponse]:
        """Return recent workflow runs with task-state rollups."""

        completed_statuses = [TaskStatus.SUCCEEDED, TaskStatus.CANCELLED]
        active_statuses = [
            TaskStatus.READY,
            TaskStatus.QUEUED,
            TaskStatus.RUNNING,
            TaskStatus.RETRY_WAIT,
            TaskStatus.CANCEL_REQUESTED,
        ]
        failed_statuses = [TaskStatus.FAILED, TaskStatus.DEAD_LETTER]
        statement = (
            select(
                WorkflowRun,
                WorkflowDefinition.name,
                func.count(TaskRun.id).label("task_count"),
                func.count(TaskRun.id)
                .filter(TaskRun.status.in_(completed_statuses))
                .label("completed_task_count"),
                func.count(TaskRun.id)
                .filter(TaskRun.status.in_(active_statuses))
                .label("active_task_count"),
                func.count(TaskRun.id)
                .filter(TaskRun.status.in_(failed_statuses))
                .label("failed_task_count"),
            )
            .join(
                WorkflowDefinition,
                WorkflowDefinition.id == WorkflowRun.workflow_definition_id,
            )
            .outerjoin(TaskRun, TaskRun.workflow_run_id == WorkflowRun.id)
            .group_by(WorkflowRun.id, WorkflowDefinition.name)
            .order_by(WorkflowRun.created_at.desc(), WorkflowRun.id)
            .limit(limit)
        )
        if status is not None:
            statement = statement.where(WorkflowRun.status == status)
        if tenant_id is not None:
            statement = statement.where(WorkflowRun.tenant_id == tenant_id)
        rows = (await self._session.execute(statement)).all()
        return [
            WorkflowRunSummaryResponse(
                **self._run_response(workflow_run).model_dump(),
                definition_name=definition_name,
                task_count=task_count,
                completed_task_count=completed_task_count,
                active_task_count=active_task_count,
                failed_task_count=failed_task_count,
            )
            for (
                workflow_run,
                definition_name,
                task_count,
                completed_task_count,
                active_task_count,
                failed_task_count,
            ) in rows
        ]

    async def cancel_run(self, workflow_run_id: UUID) -> WorkflowRunResponse:
        """Request cancellation and immediately close all non-running tasks."""

        now = datetime.now(UTC)
        async with self._session.begin():
            workflow_run = await self._session.get(
                WorkflowRun,
                workflow_run_id,
                with_for_update=True,
            )
            if workflow_run is None:
                raise WorkflowRunNotFoundError(workflow_run_id)
            if workflow_run.status in {
                WorkflowStatus.CANCEL_REQUESTED,
                WorkflowStatus.CANCELLED,
            }:
                return self._run_response(workflow_run)
            if workflow_run.status != WorkflowStatus.RUNNING:
                raise WorkflowCancellationConflictError(
                    f"Workflow '{workflow_run_id}' is already {workflow_run.status}"
                )

            transition_workflow(workflow_run, WorkflowStatus.CANCEL_REQUESTED)
            workflow_run.cancel_requested_at = now
            await append_execution_event(
                self._session,
                workflow_run_id=workflow_run.id,
                event_type="WORKFLOW_CANCEL_REQUESTED",
            )
            task_runs = list(
                (
                    await self._session.scalars(
                        select(TaskRun)
                        .where(TaskRun.workflow_run_id == workflow_run.id)
                        .order_by(TaskRun.task_key)
                        .with_for_update()
                    )
                ).all()
            )
            running_tasks = 0
            for task_run in task_runs:
                if task_run.status in {
                    TaskStatus.SUCCEEDED,
                    TaskStatus.FAILED,
                    TaskStatus.DEAD_LETTER,
                    TaskStatus.CANCELLED,
                }:
                    continue
                was_running = task_run.status == TaskStatus.RUNNING
                transition_task(task_run, TaskStatus.CANCEL_REQUESTED)
                if was_running:
                    running_tasks += 1
                    await append_execution_event(
                        self._session,
                        workflow_run_id=workflow_run.id,
                        task_run_id=task_run.id,
                        event_type="TASK_CANCEL_REQUESTED",
                        metadata={"task_key": task_run.task_key},
                    )
                    continue
                transition_task(task_run, TaskStatus.CANCELLED)
                task_run.completed_at = now
                task_run.next_retry_at = None
                await append_execution_event(
                    self._session,
                    workflow_run_id=workflow_run.id,
                    task_run_id=task_run.id,
                    event_type="TASK_CANCELLED",
                    metadata={"task_key": task_run.task_key},
                )

            if running_tasks == 0:
                transition_workflow(workflow_run, WorkflowStatus.CANCELLED)
                workflow_run.finished_at = now
                await append_execution_event(
                    self._session,
                    workflow_run_id=workflow_run.id,
                    event_type="WORKFLOW_CANCELLED",
                )
            await self._session.flush()
            await self._session.refresh(workflow_run)
        return self._run_response(workflow_run)

    async def list_task_runs(self, workflow_run_id: UUID) -> list[TaskRunResponse]:
        """Return task-run snapshots in deterministic task-key order."""

        if await self._session.get(WorkflowRun, workflow_run_id) is None:
            raise WorkflowRunNotFoundError(workflow_run_id)
        task_runs = (
            await self._session.scalars(
                select(TaskRun)
                .where(TaskRun.workflow_run_id == workflow_run_id)
                .order_by(TaskRun.task_key)
            )
        ).all()
        return [
            TaskRunResponse(
                task_run_id=task_run.id,
                task_key=task_run.task_key,
                status=task_run.status,
                priority=task_run.priority,
                remaining_dependencies=task_run.remaining_dependencies,
                attempt_count=task_run.attempt_count,
                max_attempts=task_run.max_attempts,
                assigned_worker_id=task_run.assigned_worker_id,
                lease_expires_at=task_run.lease_expires_at,
                next_retry_at=task_run.next_retry_at,
                error=task_run.error,
                started_at=task_run.started_at,
                completed_at=task_run.completed_at,
                created_at=task_run.created_at,
            )
            for task_run in task_runs
        ]

    async def list_events(self, workflow_run_id: UUID) -> list[ExecutionEventResponse]:
        """Return append-only execution events in chronological order."""

        if await self._session.get(WorkflowRun, workflow_run_id) is None:
            raise WorkflowRunNotFoundError(workflow_run_id)
        events = (
            await self._session.scalars(
                select(ExecutionEvent)
                .where(ExecutionEvent.workflow_run_id == workflow_run_id)
                .order_by(ExecutionEvent.sequence)
            )
        ).all()
        return [
            ExecutionEventResponse(
                id=event.id,
                workflow_run_id=event.workflow_run_id,
                task_run_id=event.task_run_id,
                sequence=event.sequence,
                event_type=event.event_type,
                metadata=event.metadata_,
                timestamp=event.timestamp,
            )
            for event in events
        ]

    async def list_task_attempts(self, task_run_id: UUID) -> list[TaskAttemptResponse]:
        """Return complete attempt history in attempt-number order."""

        if await self._session.get(TaskRun, task_run_id) is None:
            raise TaskRunNotFoundError(task_run_id)
        attempts = (
            await self._session.scalars(
                select(TaskAttempt)
                .where(TaskAttempt.task_run_id == task_run_id)
                .order_by(TaskAttempt.attempt_number)
            )
        ).all()
        return [
            TaskAttemptResponse(
                id=attempt.id,
                task_run_id=attempt.task_run_id,
                attempt_number=attempt.attempt_number,
                worker_id=attempt.worker_id,
                status=attempt.status,
                started_at=attempt.started_at,
                completed_at=attempt.completed_at,
                retryable=attempt.retryable,
                output=attempt.output_data,
                error=attempt.error,
            )
            for attempt in attempts
        ]

    async def list_dead_letter_tasks(self) -> list[DeadLetterTaskResponse]:
        """Return exhausted tasks for operational inspection."""

        task_runs = (
            await self._session.scalars(
                select(TaskRun)
                .where(TaskRun.status == TaskStatus.DEAD_LETTER)
                .order_by(TaskRun.completed_at.desc(), TaskRun.id)
            )
        ).all()
        return [
            DeadLetterTaskResponse(
                task_run_id=task_run.id,
                workflow_run_id=task_run.workflow_run_id,
                task_key=task_run.task_key,
                attempt_count=task_run.attempt_count,
                max_attempts=task_run.max_attempts,
                error=task_run.error,
                completed_at=task_run.completed_at,
            )
            for task_run in task_runs
        ]

    @staticmethod
    def _definition_response(
        definition: WorkflowDefinition,
        request: WorkflowDefinitionCreate,
        analysis: DagAnalysis,
    ) -> WorkflowDefinitionResponse:
        tasks = sorted(request.tasks, key=lambda task: task.task_key)
        return WorkflowDefinitionResponse(
            id=definition.id,
            name=definition.name,
            version=definition.version,
            description=definition.description,
            tasks=[
                TaskDefinitionResponse(
                    id=task.task_key,
                    handler=task.handler,
                    compensation_handler=task.compensation_handler,
                    depends_on=sorted(task.depends_on),
                    timeout_seconds=task.timeout_seconds,
                    max_attempts=task.max_attempts,
                    retry_base_seconds=task.retry_base_seconds,
                    retry_max_seconds=task.retry_max_seconds,
                    retry_jitter_ratio=task.retry_jitter_ratio,
                    priority=task.priority,
                    configuration=task.configuration,
                )
                for task in tasks
            ],
            analysis=DagAnalysisResponse(
                task_count=analysis.task_count,
                dependency_count=analysis.dependency_count,
                maximum_parallelism=analysis.maximum_parallelism,
                topological_order=list(analysis.topological_order),
            ),
            created_at=definition.created_at,
        )

    @staticmethod
    def _run_response(workflow_run: WorkflowRun) -> WorkflowRunResponse:
        return WorkflowRunResponse(
            workflow_run_id=workflow_run.id,
            workflow_definition_id=workflow_run.workflow_definition_id,
            definition_version=workflow_run.definition_version,
            tenant_id=workflow_run.tenant_id,
            status=workflow_run.status,
            input=workflow_run.input_data,
            created_at=workflow_run.created_at,
            started_at=workflow_run.started_at,
            finished_at=workflow_run.finished_at,
        )

    @staticmethod
    def _quota_response(quota: TenantQuota) -> TenantQuotaResponse:
        return TenantQuotaResponse(
            tenant_id=quota.tenant_id,
            max_running_tasks=quota.max_running_tasks,
            max_queued_tasks=quota.max_queued_tasks,
            created_at=quota.created_at,
            updated_at=quota.updated_at,
        )

    async def create_schedule(
        self,
        request: WorkflowScheduleCreate,
        *,
        now: datetime | None = None,
    ) -> WorkflowScheduleResponse:
        """Validate a 5-field cron expression and persist a recurring schedule."""

        spec = parse_cron(request.cron_expression)
        current_time = now or datetime.now(UTC)
        next_run = spec.next_run_after(current_time)

        async with self._session.begin():
            definition = await self._session.get(
                WorkflowDefinition,
                request.workflow_definition_id,
            )
            if definition is None:
                raise WorkflowDefinitionNotFoundError(request.workflow_definition_id)
            existing = await self._session.scalar(
                select(WorkflowSchedule).where(
                    WorkflowSchedule.tenant_id == request.tenant_id,
                    WorkflowSchedule.name == request.name,
                )
            )
            if existing is not None:
                raise WorkflowScheduleConflictError(
                    f"Schedule '{request.name}' already exists for tenant '{request.tenant_id}'"
                )
            await self._ensure_tenant_quota(request.tenant_id)
            schedule = WorkflowSchedule(
                name=request.name,
                workflow_definition_id=request.workflow_definition_id,
                tenant_id=request.tenant_id,
                cron_expression=spec.expression,
                input_data=request.input,
                enabled=request.enabled,
                next_run_at=next_run,
            )
            self._session.add(schedule)
            await self._session.flush()
            await self._session.refresh(schedule)
        return self._schedule_response(schedule)

    async def list_schedules(
        self,
        *,
        limit: int = 100,
        tenant_id: UUID | None = None,
    ) -> list[WorkflowScheduleResponse]:
        """Return persisted cron schedules ordered by next trigger time."""

        statement = (
            select(WorkflowSchedule)
            .order_by(WorkflowSchedule.next_run_at.asc(), WorkflowSchedule.id.asc())
            .limit(limit)
        )
        if tenant_id is not None:
            statement = statement.where(WorkflowSchedule.tenant_id == tenant_id)
        rows = (await self._session.scalars(statement)).all()
        return [self._schedule_response(row) for row in rows]

    async def delete_schedule(self, schedule_id: UUID) -> None:
        """Delete a recurring workflow schedule."""

        async with self._session.begin():
            schedule = await self._session.get(
                WorkflowSchedule,
                schedule_id,
                with_for_update=True,
            )
            if schedule is None:
                raise WorkflowScheduleNotFoundError(schedule_id)
            await self._session.delete(schedule)

    @staticmethod
    def _schedule_response(schedule: WorkflowSchedule) -> WorkflowScheduleResponse:
        return WorkflowScheduleResponse(
            id=schedule.id,
            name=schedule.name,
            workflow_definition_id=schedule.workflow_definition_id,
            tenant_id=schedule.tenant_id,
            cron_expression=schedule.cron_expression,
            input=schedule.input_data,
            enabled=schedule.enabled,
            next_run_at=schedule.next_run_at,
            last_run_at=schedule.last_run_at,
            last_workflow_run_id=schedule.last_workflow_run_id,
            created_at=schedule.created_at,
            updated_at=schedule.updated_at,
        )
