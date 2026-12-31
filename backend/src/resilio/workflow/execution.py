"""Transactional database-queue claim and completion operations."""

from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID, uuid4, uuid5

from sqlalchemy import and_, func, select, text, update
from sqlalchemy.ext.asyncio import AsyncSession

from resilio.db.models import (
    AttemptStatus,
    ExecutionEvent,
    TaskAttempt,
    TaskDefinition,
    TaskDependency,
    TaskRun,
    TaskStatus,
    TenantQuota,
    Worker,
    WorkerStatus,
    WorkflowRun,
    WorkflowStatus,
)
from resilio.db.session import Database
from resilio.worker.contracts import ClaimedTask
from resilio.workflow.errors import TaskRunNotFoundError, WorkflowRunNotFoundError
from resilio.workflow.events import append_execution_event
from resilio.workflow.retry import retry_delay_seconds
from resilio.workflow.state_machine import (
    EntityKind,
    InvalidStateTransitionError,
    transition_task,
    transition_workflow,
)


class DependencyInvariantError(RuntimeError):
    """A dependency counter would violate the persisted DAG invariant."""


class WorkerNotFoundError(LookupError):
    """A task claim references an unregistered worker."""


class WorkerCapacityError(RuntimeError):
    """A worker cannot claim above its configured capacity."""


class TenantCapacityError(RuntimeError):
    """A tenant cannot claim above its configured running-task limit."""


class TaskOwnershipError(RuntimeError):
    """A worker attempts to finish a task assigned to another worker."""


class StaleLeaseError(RuntimeError):
    """A worker operation carries expired or replaced task ownership."""


class TaskCancellationRequestedError(RuntimeError):
    """A worker must cooperatively stop a task whose workflow was cancelled."""


@dataclass(frozen=True)
class TaskFailureResult:
    """Persisted disposition of a failed attempt."""

    status: TaskStatus
    next_retry_at: datetime | None


class TaskExecutionService:
    """Commit task ownership, outcomes, and dependency changes in PostgreSQL."""

    def __init__(
        self,
        database: Database,
        *,
        lease_duration_seconds: float = 30,
        now: Callable[[], datetime] | None = None,
    ) -> None:
        if lease_duration_seconds <= 0:
            raise ValueError("Lease duration must be positive")
        self._database = database
        self._lease_duration = timedelta(seconds=lease_duration_seconds)
        self._now = now or (lambda: datetime.now(UTC))

    async def claim_task(
        self,
        task_run_id: UUID,
        *,
        worker_id: UUID | None = None,
    ) -> ClaimedTask:
        """Transition exactly one queued task into running state."""

        async with self._database.session() as session:
            async with session.begin():
                identity = (
                    await session.execute(
                        select(TaskRun.workflow_run_id, WorkflowRun.tenant_id)
                        .join(WorkflowRun, WorkflowRun.id == TaskRun.workflow_run_id)
                        .where(TaskRun.id == task_run_id)
                    )
                ).one_or_none()
                if identity is None:
                    raise TaskRunNotFoundError(task_run_id)

                workflow_run = await session.get(
                    WorkflowRun,
                    identity.workflow_run_id,
                    with_for_update=True,
                )
                if workflow_run is None:
                    raise WorkflowRunNotFoundError(identity.workflow_run_id)
                task_run = await session.get(TaskRun, task_run_id, with_for_update=True)
                if task_run is None:
                    raise TaskRunNotFoundError(task_run_id)

                eligible = (
                    workflow_run.status == WorkflowStatus.RUNNING and not task_run.is_compensation
                ) or (workflow_run.status == WorkflowStatus.FAILED and task_run.is_compensation)
                if not eligible:
                    raise InvalidStateTransitionError(
                        EntityKind.WORKFLOW, workflow_run.status, WorkflowStatus.RUNNING
                    )

                await session.execute(
                    text("SELECT pg_advisory_xact_lock(hashtextextended(:tenant, 0))"),
                    {"tenant": f"tenant-running:{identity.tenant_id}"},
                )
                quota = await session.get(
                    TenantQuota,
                    identity.tenant_id,
                    with_for_update=True,
                )
                if quota is None:
                    raise DependencyInvariantError(
                        f"Tenant quota '{identity.tenant_id}' was not found"
                    )
                running_for_tenant = await session.scalar(
                    select(func.count())
                    .select_from(TaskRun)
                    .join(WorkflowRun, WorkflowRun.id == TaskRun.workflow_run_id)
                    .where(
                        WorkflowRun.tenant_id == identity.tenant_id,
                        TaskRun.status.in_([TaskStatus.RUNNING, TaskStatus.CANCEL_REQUESTED]),
                    )
                )
                if (running_for_tenant or 0) >= quota.max_running_tasks:
                    raise TenantCapacityError(
                        f"Tenant '{identity.tenant_id}' is at running-task capacity"
                    )

                worker: Worker | None = None
                if worker_id is not None:
                    worker = await session.get(Worker, worker_id, with_for_update=True)
                    if worker is None:
                        raise WorkerNotFoundError(f"Worker '{worker_id}' was not found")
                    if worker.status != WorkerStatus.ONLINE:
                        raise WorkerCapacityError(f"Worker '{worker_id}' is not online")
                    if worker.active_tasks >= worker.capacity:
                        raise WorkerCapacityError(f"Worker '{worker_id}' is at capacity")

                task_definition = await session.get(TaskDefinition, task_run.task_definition_id)
                if task_definition is None:
                    raise DependencyInvariantError(
                        f"Task definition '{task_run.task_definition_id}' was not found"
                    )

                now = self._now()
                transition_task(task_run, TaskStatus.RUNNING)
                task_run.started_at = now
                task_run.error = None
                task_run.output_data = None
                task_run.attempt_count += 1
                lease_token: UUID | None = None
                lease_expires_at: datetime | None = None
                if worker is not None:
                    lease_token = uuid4()
                    lease_expires_at = now + self._lease_duration
                    task_run.assigned_worker_id = worker.id
                    task_run.lease_token = lease_token
                    task_run.lease_expires_at = lease_expires_at
                    worker.active_tasks += 1
                session.add(
                    TaskAttempt(
                        task_run_id=task_run.id,
                        attempt_number=task_run.attempt_count,
                        worker_id=worker.id if worker is not None else None,
                        lease_token=lease_token,
                        status=AttemptStatus.RUNNING,
                        started_at=now,
                    )
                )
                await append_execution_event(
                    session,
                    workflow_run_id=workflow_run.id,
                    task_run_id=task_run.id,
                    event_type="TASK_CLAIMED",
                    metadata={
                        "task_key": task_run.task_key,
                        "worker_id": str(worker_id) if worker_id is not None else None,
                        "attempt": task_run.attempt_count,
                        "lease_expires_at": (
                            lease_expires_at.isoformat() if lease_expires_at is not None else None
                        ),
                    },
                )
                claim = ClaimedTask(
                    task_run_id=task_run.id,
                    workflow_run_id=task_run.workflow_run_id,
                    task_key=task_run.task_key,
                    handler=task_run.dynamic_handler or task_definition.handler,
                    input_data=task_run.input_data,
                    configuration=task_definition.configuration,
                    timeout_seconds=task_definition.timeout_seconds,
                    attempt_number=task_run.attempt_count,
                    lease_token=lease_token,
                    lease_expires_at=lease_expires_at,
                )
            return claim

    async def complete_task(
        self,
        task_run_id: UUID,
        *,
        output: dict[str, Any] | None = None,
        worker_id: UUID | None = None,
        lease_token: UUID | None = None,
    ) -> None:
        """Commit success, dependency activation, and workflow completion atomically."""

        async with self._database.session() as session:
            async with session.begin():
                identity = (
                    await session.execute(
                        select(TaskRun.workflow_run_id).where(TaskRun.id == task_run_id)
                    )
                ).one_or_none()
                if identity is None:
                    raise TaskRunNotFoundError(task_run_id)

                workflow_run = await session.get(
                    WorkflowRun,
                    identity.workflow_run_id,
                    with_for_update=True,
                )
                if workflow_run is None:
                    raise WorkflowRunNotFoundError(identity.workflow_run_id)
                task_run = await session.get(TaskRun, task_run_id, with_for_update=True)
                if task_run is None:
                    raise TaskRunNotFoundError(task_run_id)

                now = self._now()
                worker = await self._lock_assigned_worker(
                    session,
                    task_run,
                    worker_id=worker_id,
                    lease_token=lease_token,
                    now=now,
                )
                attempt = await self._lock_current_attempt(session, task_run)

                if (
                    workflow_run.status == WorkflowStatus.FAILED
                    and not task_run.is_compensation
                    and task_run.status == TaskStatus.RUNNING
                ):
                    transition_task(task_run, TaskStatus.CANCEL_REQUESTED)
                if task_run.status == TaskStatus.CANCEL_REQUESTED:
                    await self._finalize_cancelled_task(
                        session,
                        workflow_run=workflow_run,
                        task_run=task_run,
                        attempt=attempt,
                        worker=worker,
                        now=now,
                        reason="completion_after_cancellation",
                    )
                    return

                transition_task(task_run, TaskStatus.SUCCEEDED)
                task_run.output_data = output
                task_run.completed_at = now
                task_run.lease_token = None
                task_run.lease_expires_at = None
                task_run.next_retry_at = None
                task_run.error = None
                attempt.status = AttemptStatus.SUCCEEDED
                attempt.completed_at = now
                attempt.output_data = output
                await append_execution_event(
                    session,
                    workflow_run_id=workflow_run.id,
                    task_run_id=task_run.id,
                    event_type="TASK_SUCCEEDED",
                    metadata={
                        "task_key": task_run.task_key,
                        "worker_id": str(worker_id) if worker_id is not None else None,
                    },
                )
                if worker is not None:
                    worker.active_tasks -= 1
                    worker.completed_tasks += 1

                if task_run.is_compensation:
                    await self._maybe_finish_compensation(session, workflow_run=workflow_run)
                    return

                spawned_count = await self._spawn_dynamic_tasks(
                    session,
                    workflow_run=workflow_run,
                    parent_task_run=task_run,
                    output=output,
                )

                child_task_runs = list(
                    (
                        await session.scalars(
                            select(TaskRun)
                            .join(
                                TaskDependency,
                                and_(
                                    TaskDependency.workflow_definition_id
                                    == workflow_run.workflow_definition_id,
                                    TaskDependency.child_task_key == TaskRun.task_key,
                                ),
                            )
                            .where(
                                TaskRun.workflow_run_id == workflow_run.id,
                                TaskDependency.parent_task_key == task_run.task_key,
                            )
                            .order_by(TaskRun.task_key)
                            .with_for_update(of=TaskRun)
                        )
                    ).all()
                )
                for child_task_run in child_task_runs:
                    if child_task_run.status != TaskStatus.BLOCKED:
                        raise DependencyInvariantError(
                            f"Child task '{child_task_run.task_key}' was not BLOCKED"
                        )
                    if child_task_run.remaining_dependencies <= 0:
                        raise DependencyInvariantError(
                            f"Child task '{child_task_run.task_key}' has invalid dependency count"
                        )

                    child_task_run.remaining_dependencies -= 1
                    if child_task_run.remaining_dependencies == 0:
                        transition_task(child_task_run, TaskStatus.READY)
                        await append_execution_event(
                            session,
                            workflow_run_id=workflow_run.id,
                            task_run_id=child_task_run.id,
                            event_type="TASK_READY",
                            metadata={"task_key": child_task_run.task_key},
                        )

                await session.flush()
                remaining_tasks = await session.scalar(
                    update(WorkflowRun)
                    .where(WorkflowRun.id == workflow_run.id)
                    .values(remaining_tasks=WorkflowRun.remaining_tasks + spawned_count - 1)
                    .returning(WorkflowRun.remaining_tasks)
                    .execution_options(synchronize_session=False)
                )
                if remaining_tasks is None or remaining_tasks < 0:
                    raise DependencyInvariantError(
                        f"Workflow '{workflow_run.id}' has invalid remaining task count"
                    )
                workflow_run.remaining_tasks = remaining_tasks
                if remaining_tasks == 0:
                    if workflow_run.status == WorkflowStatus.RUNNING:
                        transition_workflow(workflow_run, WorkflowStatus.SUCCEEDED)
                        workflow_run.finished_at = now
                        await append_execution_event(
                            session,
                            workflow_run_id=workflow_run.id,
                            event_type="WORKFLOW_SUCCEEDED",
                        )

    async def fail_task(
        self,
        task_run_id: UUID,
        *,
        error_type: str,
        error_message: str,
        retryable: bool = False,
        timed_out: bool = False,
        worker_id: UUID | None = None,
        lease_token: UUID | None = None,
    ) -> TaskFailureResult:
        """Persist an attempt failure and choose retry, failure, or dead letter."""

        async with self._database.session() as session:
            async with session.begin():
                identity = (
                    await session.execute(
                        select(TaskRun.workflow_run_id).where(TaskRun.id == task_run_id)
                    )
                ).one_or_none()
                if identity is None:
                    raise TaskRunNotFoundError(task_run_id)

                workflow_run = await session.get(
                    WorkflowRun,
                    identity.workflow_run_id,
                    with_for_update=True,
                )
                if workflow_run is None:
                    raise WorkflowRunNotFoundError(identity.workflow_run_id)
                task_run = await session.get(TaskRun, task_run_id, with_for_update=True)
                if task_run is None:
                    raise TaskRunNotFoundError(task_run_id)
                now = self._now()
                worker = await self._lock_assigned_worker(
                    session,
                    task_run,
                    worker_id=worker_id,
                    lease_token=lease_token,
                    now=now,
                )
                attempt = await self._lock_current_attempt(session, task_run)
                task_definition = await session.get(
                    TaskDefinition,
                    task_run.task_definition_id,
                )
                if task_definition is None:
                    raise DependencyInvariantError(
                        f"Task definition '{task_run.task_definition_id}' was not found"
                    )

                if (
                    workflow_run.status == WorkflowStatus.FAILED
                    and not task_run.is_compensation
                    and task_run.status == TaskStatus.RUNNING
                ):
                    transition_task(task_run, TaskStatus.CANCEL_REQUESTED)
                if task_run.status == TaskStatus.CANCEL_REQUESTED:
                    await self._finalize_cancelled_task(
                        session,
                        workflow_run=workflow_run,
                        task_run=task_run,
                        attempt=attempt,
                        worker=worker,
                        now=now,
                        reason="failure_after_cancellation",
                    )
                    return TaskFailureResult(
                        status=TaskStatus.CANCELLED,
                        next_retry_at=None,
                    )

                error = {"type": error_type, "message": error_message}
                attempt.status = AttemptStatus.TIMED_OUT if timed_out else AttemptStatus.FAILED
                attempt.completed_at = now
                attempt.retryable = retryable
                attempt.error = error
                task_run.error = error
                task_run.lease_token = None
                task_run.lease_expires_at = None
                task_run.assigned_worker_id = None
                await append_execution_event(
                    session,
                    workflow_run_id=workflow_run.id,
                    task_run_id=task_run.id,
                    event_type="TASK_TIMED_OUT" if timed_out else "TASK_ATTEMPT_FAILED",
                    metadata={
                        "task_key": task_run.task_key,
                        "worker_id": str(worker_id) if worker_id is not None else None,
                        "error_type": error_type,
                        "attempt": task_run.attempt_count,
                        "retryable": retryable,
                    },
                )
                if worker is not None:
                    worker.active_tasks -= 1
                    worker.failed_tasks += 1

                next_retry_at: datetime | None = None
                if retryable and task_run.attempt_count < task_run.max_attempts:
                    delay = retry_delay_seconds(
                        task_run_id=task_run.id,
                        attempt_number=task_run.attempt_count,
                        base_seconds=task_definition.retry_base_seconds,
                        max_seconds=task_definition.retry_max_seconds,
                        jitter_ratio=task_definition.retry_jitter_ratio,
                    )
                    next_retry_at = now + timedelta(seconds=delay)
                    transition_task(task_run, TaskStatus.RETRY_WAIT)
                    task_run.next_retry_at = next_retry_at
                    task_run.queued_at = None
                    task_run.started_at = None
                    task_run.completed_at = None
                    await append_execution_event(
                        session,
                        workflow_run_id=workflow_run.id,
                        task_run_id=task_run.id,
                        event_type="TASK_RETRY_SCHEDULED",
                        metadata={
                            "task_key": task_run.task_key,
                            "attempt": task_run.attempt_count,
                            "next_retry_at": next_retry_at.isoformat(),
                        },
                    )
                else:
                    target = TaskStatus.DEAD_LETTER if retryable else TaskStatus.FAILED
                    transition_task(task_run, target)
                    task_run.next_retry_at = None
                    task_run.completed_at = now
                    terminal_event = (
                        "TASK_DEAD_LETTERED" if target == TaskStatus.DEAD_LETTER else "TASK_FAILED"
                    )
                    await append_execution_event(
                        session,
                        workflow_run_id=workflow_run.id,
                        task_run_id=task_run.id,
                        event_type=terminal_event,
                        metadata={
                            "task_key": task_run.task_key,
                            "attempt": task_run.attempt_count,
                            "error_type": error_type,
                        },
                    )
                    await self.fail_workflow(
                        session, workflow_run=workflow_run, failed_task_run=task_run, now=now
                    )
                return TaskFailureResult(
                    status=task_run.status,
                    next_retry_at=next_retry_at,
                )

    async def heartbeat_task(
        self,
        task_run_id: UUID,
        *,
        worker_id: UUID,
        lease_token: UUID,
    ) -> datetime:
        """Extend a current, unexpired lease or reject stale ownership."""

        async with self._database.session() as session:
            async with session.begin():
                identity = (
                    await session.execute(
                        select(TaskRun.workflow_run_id).where(TaskRun.id == task_run_id)
                    )
                ).one_or_none()
                if identity is None:
                    raise TaskRunNotFoundError(task_run_id)
                workflow_run = await session.get(
                    WorkflowRun,
                    identity.workflow_run_id,
                    with_for_update=True,
                )
                if workflow_run is None:
                    raise WorkflowRunNotFoundError(identity.workflow_run_id)
                task_run = await session.get(TaskRun, task_run_id, with_for_update=True)
                if task_run is None:
                    raise TaskRunNotFoundError(task_run_id)
                now = self._now()
                await self._lock_assigned_worker(
                    session,
                    task_run,
                    worker_id=worker_id,
                    lease_token=lease_token,
                    now=now,
                )
                if task_run.status == TaskStatus.CANCEL_REQUESTED:
                    raise TaskCancellationRequestedError(
                        f"Task '{task_run.id}' cancellation was requested"
                    )
                lease_expires_at = now + self._lease_duration
                task_run.lease_expires_at = lease_expires_at
                return lease_expires_at

    @staticmethod
    async def _finalize_cancelled_task(
        session: AsyncSession,
        *,
        workflow_run: WorkflowRun,
        task_run: TaskRun,
        attempt: TaskAttempt,
        worker: Worker | None,
        now: datetime,
        reason: str,
    ) -> None:
        transition_task(task_run, TaskStatus.CANCELLED)
        task_run.completed_at = now
        task_run.assigned_worker_id = None
        task_run.lease_token = None
        task_run.lease_expires_at = None
        task_run.next_retry_at = None
        task_run.error = {"type": "TaskCancelled", "message": reason}
        attempt.status = AttemptStatus.CANCELLED
        attempt.completed_at = now
        attempt.retryable = False
        attempt.error = task_run.error
        if worker is not None:
            worker.active_tasks -= 1
        await append_execution_event(
            session,
            workflow_run_id=workflow_run.id,
            task_run_id=task_run.id,
            event_type="TASK_CANCELLED",
            metadata={"task_key": task_run.task_key, "reason": reason},
        )
        await session.flush()
        tasks_awaiting_cancellation = await session.scalar(
            select(func.count())
            .select_from(TaskRun)
            .where(
                TaskRun.workflow_run_id == workflow_run.id,
                TaskRun.status == TaskStatus.CANCEL_REQUESTED,
            )
        )
        if (
            tasks_awaiting_cancellation == 0
            and workflow_run.status == WorkflowStatus.CANCEL_REQUESTED
        ):
            transition_workflow(workflow_run, WorkflowStatus.CANCELLED)
            workflow_run.finished_at = now
            await append_execution_event(
                session,
                workflow_run_id=workflow_run.id,
                event_type="WORKFLOW_CANCELLED",
            )

        await TaskExecutionService._maybe_finish_compensation(session, workflow_run=workflow_run)

    @staticmethod
    async def fail_workflow(
        session: AsyncSession,
        *,
        workflow_run: WorkflowRun,
        failed_task_run: TaskRun,
        now: datetime,
    ) -> None:
        """Under the workflow lock, stop ordinary work and create compensation once."""
        if workflow_run.status != WorkflowStatus.RUNNING:
            return
        transition_workflow(workflow_run, WorkflowStatus.FAILED)
        workflow_run.finished_at = now
        await append_execution_event(
            session,
            workflow_run_id=workflow_run.id,
            event_type="WORKFLOW_FAILED",
            metadata={"failed_task_key": failed_task_run.task_key},
        )
        ordinary = (
            await session.scalars(
                select(TaskRun)
                .where(
                    TaskRun.workflow_run_id == workflow_run.id,
                    TaskRun.is_compensation.is_(False),
                    TaskRun.status.in_(
                        [
                            TaskStatus.BLOCKED,
                            TaskStatus.READY,
                            TaskStatus.QUEUED,
                            TaskStatus.RUNNING,
                            TaskStatus.RETRY_WAIT,
                        ]
                    ),
                )
                .order_by(TaskRun.id)
                .with_for_update()
            )
        ).all()
        for task in ordinary:
            was_running = task.status == TaskStatus.RUNNING
            transition_task(task, TaskStatus.CANCEL_REQUESTED)
            if not was_running:
                transition_task(task, TaskStatus.CANCELLED)
                task.completed_at = now
                task.next_retry_at = None
                task.lease_token = None
                task.lease_expires_at = None
                task.assigned_worker_id = None
            await append_execution_event(
                session,
                workflow_run_id=workflow_run.id,
                task_run_id=task.id,
                event_type="TASK_CANCEL_REQUESTED" if was_running else "TASK_CANCELLED",
                metadata={"task_key": task.task_key, "reason": "workflow_failed"},
            )
        await TaskExecutionService._trigger_saga_compensations(session, workflow_run=workflow_run)
        await TaskExecutionService._maybe_finish_compensation(session, workflow_run=workflow_run)

    @staticmethod
    async def _maybe_finish_compensation(
        session: AsyncSession, *, workflow_run: WorkflowRun
    ) -> None:
        """Count only compensation on FAILED runs; emit completion once after quiescence."""
        if workflow_run.status != WorkflowStatus.FAILED:
            return
        await session.flush()
        tasks = (
            await session.scalars(select(TaskRun).where(TaskRun.workflow_run_id == workflow_run.id))
        ).all()
        compensations = [task for task in tasks if task.is_compensation]
        workflow_run.remaining_tasks = sum(
            task.status != TaskStatus.SUCCEEDED for task in compensations
        )
        terminal = {
            TaskStatus.SUCCEEDED,
            TaskStatus.FAILED,
            TaskStatus.DEAD_LETTER,
            TaskStatus.CANCELLED,
        }
        if (
            not compensations
            or workflow_run.remaining_tasks
            or any(not task.is_compensation and task.status not in terminal for task in tasks)
        ):
            return
        completed_event = await session.scalar(
            select(ExecutionEvent.id)
            .where(
                ExecutionEvent.workflow_run_id == workflow_run.id,
                ExecutionEvent.event_type == "SAGA_COMPENSATION_COMPLETED",
            )
            .limit(1)
        )
        if completed_event is None:
            await append_execution_event(
                session,
                workflow_run_id=workflow_run.id,
                event_type="SAGA_COMPENSATION_COMPLETED",
            )

    @staticmethod
    async def _generated_key(
        session: AsyncSession, *, workflow_run_id: UUID, preferred: str, task_id: UUID
    ) -> str:
        """Keep readable keys when possible without exceeding or colliding with user keys."""
        candidate = preferred if len(preferred) <= 120 else f"generated_{task_id.hex}"
        collision = 0
        while (
            await session.scalar(
                select(TaskRun.id).where(
                    TaskRun.workflow_run_id == workflow_run_id, TaskRun.task_key == candidate
                )
            )
            is not None
        ):
            collision += 1
            candidate = f"generated_{task_id.hex}_{collision}"
        return candidate

    @staticmethod
    async def _lock_current_attempt(
        session: AsyncSession,
        task_run: TaskRun,
    ) -> TaskAttempt:
        attempt = await session.scalar(
            select(TaskAttempt)
            .where(
                TaskAttempt.task_run_id == task_run.id,
                TaskAttempt.attempt_number == task_run.attempt_count,
            )
            .with_for_update()
        )
        if attempt is None or attempt.status != AttemptStatus.RUNNING:
            raise DependencyInvariantError(f"Task '{task_run.id}' has no current running attempt")
        return attempt

    @staticmethod
    async def _lock_assigned_worker(
        session: AsyncSession,
        task_run: TaskRun,
        *,
        worker_id: UUID | None,
        lease_token: UUID | None,
        now: datetime,
    ) -> Worker | None:
        """Validate assignment and lock the worker capacity row."""

        assigned_worker_id = task_run.assigned_worker_id
        if assigned_worker_id is None:
            if worker_id is not None:
                raise StaleLeaseError("Task no longer has distributed worker ownership")
            return None
        if worker_id != assigned_worker_id:
            raise StaleLeaseError(
                f"Task belongs to worker '{assigned_worker_id}', not '{worker_id}'"
            )
        if lease_token is None or task_run.lease_token != lease_token:
            raise StaleLeaseError("Task lease token does not match current ownership")
        if task_run.lease_expires_at is None or task_run.lease_expires_at <= now:
            raise StaleLeaseError("Task lease has expired")
        worker = await session.get(Worker, assigned_worker_id, with_for_update=True)
        if worker is None:
            raise WorkerNotFoundError(f"Worker '{assigned_worker_id}' was not found")
        if worker.active_tasks <= 0:
            raise DependencyInvariantError(
                f"Worker '{assigned_worker_id}' has no active capacity to release"
            )
        return worker

    @staticmethod
    async def _spawn_dynamic_tasks(
        session: AsyncSession,
        *,
        workflow_run: WorkflowRun,
        parent_task_run: TaskRun,
        output: dict[str, Any] | None,
    ) -> int:
        """Materialize runtime dynamic fan-out sub-tasks emitted by a completed task."""

        if (
            workflow_run.status != WorkflowStatus.RUNNING
            or parent_task_run.is_compensation
            or not output
            or not isinstance(output.get("dynamic_tasks"), list)
        ):
            return 0
        specs = output["dynamic_tasks"]
        spawned = 0
        for index, raw_spec in enumerate(specs):
            if not isinstance(raw_spec, dict):
                continue
            sub_id = str(raw_spec.get("id") or f"item_{index}")
            handler_name = str(raw_spec.get("handler") or "noop")
            sub_input = raw_spec.get("input")
            task_input = (
                dict(sub_input)
                if isinstance(sub_input, dict)
                else parent_task_run.input_data.copy()
            )
            dynamic_id = uuid5(parent_task_run.id, f"fanout:{sub_id}")
            if await session.get(TaskRun, dynamic_id) is not None:
                continue
            dynamic_key = await TaskExecutionService._generated_key(
                session,
                workflow_run_id=workflow_run.id,
                preferred=f"{parent_task_run.task_key}__fanout__{sub_id}",
                task_id=dynamic_id,
            )
            dynamic_task = TaskRun(
                id=dynamic_id,
                workflow_run_id=workflow_run.id,
                task_definition_id=parent_task_run.task_definition_id,
                task_key=dynamic_key,
                dynamic_handler=handler_name,
                status=TaskStatus.READY,
                priority=parent_task_run.priority,
                remaining_dependencies=0,
                attempt_count=0,
                max_attempts=parent_task_run.max_attempts,
                input_data=task_input,
            )
            session.add(dynamic_task)
            await session.flush()
            await append_execution_event(
                session,
                workflow_run_id=workflow_run.id,
                task_run_id=dynamic_task.id,
                event_type="TASK_READY",
                metadata={
                    "task_key": dynamic_key,
                    "reason": "dynamic_fan_out",
                    "parent_task_key": parent_task_run.task_key,
                },
            )
            spawned += 1
        return spawned

    @staticmethod
    async def _trigger_saga_compensations(
        session: AsyncSession,
        *,
        workflow_run: WorkflowRun,
    ) -> int:
        """Schedule saga compensation tasks for succeeded tasks with a compensation handler."""

        succeeded_rows = (
            await session.execute(
                select(TaskRun, TaskDefinition)
                .join(TaskDefinition, TaskDefinition.id == TaskRun.task_definition_id)
                .where(
                    TaskRun.workflow_run_id == workflow_run.id,
                    TaskRun.status == TaskStatus.SUCCEEDED,
                    TaskRun.dynamic_handler.is_(None),
                    TaskDefinition.compensation_handler.is_not(None),
                )
                .order_by(TaskRun.completed_at.desc(), TaskRun.task_key.asc())
            )
        ).all()
        scheduled = 0
        for completed_task, definition in succeeded_rows:
            comp_id = uuid5(completed_task.id, "compensation")
            if (
                await session.get(TaskRun, comp_id) is not None
                or definition.compensation_handler is None
            ):
                continue
            comp_key = await TaskExecutionService._generated_key(
                session,
                workflow_run_id=workflow_run.id,
                preferred=f"{completed_task.task_key}__compensate",
                task_id=comp_id,
            )
            comp_input = completed_task.input_data.copy()
            if completed_task.output_data is not None:
                comp_input["compensated_output"] = completed_task.output_data
            comp_task = TaskRun(
                id=comp_id,
                is_compensation=True,
                workflow_run_id=workflow_run.id,
                task_definition_id=definition.id,
                task_key=comp_key,
                dynamic_handler=definition.compensation_handler,
                status=TaskStatus.READY,
                priority=completed_task.priority + 10,
                remaining_dependencies=0,
                attempt_count=0,
                max_attempts=definition.max_attempts,
                input_data=comp_input,
            )
            session.add(comp_task)
            await session.flush()
            await append_execution_event(
                session,
                workflow_run_id=workflow_run.id,
                task_run_id=comp_task.id,
                event_type="SAGA_COMPENSATION_READY",
                metadata={
                    "task_key": comp_key,
                    "compensates_task_key": completed_task.task_key,
                    "handler": definition.compensation_handler,
                },
            )
            scheduled += 1
        return scheduled
