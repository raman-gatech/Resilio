"""Transactional lease expiry and worker-liveness recovery."""

import asyncio
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from uuid import UUID

from sqlalchemy import func, select

from resilio.db.models import (
    AttemptStatus,
    TaskAttempt,
    TaskDefinition,
    TaskRun,
    TaskStatus,
    Worker,
    WorkerStatus,
    WorkflowRun,
    WorkflowStatus,
)
from resilio.db.session import Database
from resilio.observability.metrics import LEASE_EXPIRATIONS
from resilio.workflow.events import append_execution_event
from resilio.workflow.execution import TaskExecutionService
from resilio.workflow.retry import retry_delay_seconds
from resilio.workflow.state_machine import transition_task, transition_workflow


@dataclass(frozen=True)
class ReaperBatchResult:
    """Observed outcome of one worker/task expiry scan."""

    dead_workers: int
    recovered_tasks: int


class LeaseReaper:
    """Fence expired owners and route attempts through the retry policy."""

    def __init__(
        self,
        database: Database,
        *,
        worker_dead_after_seconds: float = 10,
        batch_size: int = 100,
        now: Callable[[], datetime] | None = None,
    ) -> None:
        if worker_dead_after_seconds <= 0:
            raise ValueError("Worker dead threshold must be positive")
        if batch_size < 1:
            raise ValueError("Reaper batch size must be positive")
        self._database = database
        self._worker_dead_after = timedelta(seconds=worker_dead_after_seconds)
        self._batch_size = batch_size
        self._now = now or (lambda: datetime.now(UTC))

    async def reap_once(self) -> ReaperBatchResult:
        """Mark silent workers dead and recover each expired task at most once."""

        now = self._now()
        dead_workers = await self._mark_dead_workers(now)
        recovered_tasks = await self._recover_expired_tasks(now)
        if recovered_tasks:
            LEASE_EXPIRATIONS.inc(recovered_tasks)
        return ReaperBatchResult(
            dead_workers=dead_workers,
            recovered_tasks=recovered_tasks,
        )

    async def _mark_dead_workers(self, now: datetime) -> int:
        cutoff = now - self._worker_dead_after
        async with self._database.session() as session:
            async with session.begin():
                workers = list(
                    (
                        await session.scalars(
                            select(Worker)
                            .where(
                                Worker.status == WorkerStatus.ONLINE,
                                Worker.last_heartbeat_at <= cutoff,
                            )
                            .order_by(Worker.last_heartbeat_at, Worker.id)
                            .limit(self._batch_size)
                            .with_for_update(skip_locked=True)
                        )
                    ).all()
                )
                for worker in workers:
                    worker.status = WorkerStatus.DEAD
                return len(workers)

    async def _recover_expired_tasks(self, now: datetime) -> int:
        async with self._database.session() as session:
            candidates = (
                await session.execute(
                    select(TaskRun.id, TaskRun.workflow_run_id)
                    .where(
                        TaskRun.status.in_([TaskStatus.RUNNING, TaskStatus.CANCEL_REQUESTED]),
                        TaskRun.lease_expires_at.is_not(None),
                        TaskRun.lease_expires_at <= now,
                    )
                    .order_by(TaskRun.lease_expires_at, TaskRun.id)
                    .limit(self._batch_size)
                )
            ).all()

        recovered = 0
        for task_run_id, workflow_run_id in candidates:
            if await self._recover_task(task_run_id, workflow_run_id, now):
                recovered += 1
        return recovered

    async def _recover_task(
        self,
        task_run_id: UUID,
        workflow_run_id: UUID,
        now: datetime,
    ) -> bool:
        async with self._database.session() as session:
            async with session.begin():
                workflow_run = await session.get(
                    WorkflowRun,
                    workflow_run_id,
                    with_for_update=True,
                )
                if workflow_run is None:
                    return False
                task_run = await session.get(TaskRun, task_run_id, with_for_update=True)
                if (
                    task_run is None
                    or task_run.status not in {TaskStatus.RUNNING, TaskStatus.CANCEL_REQUESTED}
                    or task_run.lease_expires_at is None
                    or task_run.lease_expires_at > now
                ):
                    return False

                task_definition = await session.get(
                    TaskDefinition,
                    task_run.task_definition_id,
                )
                if task_definition is None:
                    raise RuntimeError(
                        f"Task definition '{task_run.task_definition_id}' was not found"
                    )
                attempt = await session.scalar(
                    select(TaskAttempt)
                    .where(
                        TaskAttempt.task_run_id == task_run.id,
                        TaskAttempt.attempt_number == task_run.attempt_count,
                    )
                    .with_for_update()
                )
                if attempt is None or attempt.status != AttemptStatus.RUNNING:
                    raise RuntimeError(f"Task '{task_run.id}' has no current running attempt")

                previous_worker_id = task_run.assigned_worker_id
                worker: Worker | None = None
                if previous_worker_id is not None:
                    worker = await session.get(Worker, previous_worker_id, with_for_update=True)
                    if worker is not None and worker.active_tasks > 0:
                        worker.active_tasks -= 1

                cancellation_pending = task_run.status == TaskStatus.CANCEL_REQUESTED
                error = (
                    {
                        "type": "TaskCancelled",
                        "message": "Cancellation completed after ownership lease expired",
                    }
                    if cancellation_pending
                    else {
                        "type": "LeaseExpiredError",
                        "message": "Task ownership lease expired before completion",
                    }
                )
                attempt.status = AttemptStatus.ABANDONED
                attempt.completed_at = now
                attempt.retryable = not cancellation_pending
                attempt.error = error
                task_run.error = error
                task_run.assigned_worker_id = None
                task_run.lease_token = None
                task_run.lease_expires_at = None
                task_run.queued_at = None
                task_run.started_at = None
                await append_execution_event(
                    session,
                    workflow_run_id=workflow_run.id,
                    task_run_id=task_run.id,
                    event_type="TASK_LEASE_EXPIRED",
                    metadata={
                        "task_key": task_run.task_key,
                        "worker_id": (
                            str(previous_worker_id) if previous_worker_id is not None else None
                        ),
                        "attempt": task_run.attempt_count,
                    },
                )
                if cancellation_pending:
                    transition_task(task_run, TaskStatus.CANCELLED)
                    task_run.completed_at = now
                    task_run.next_retry_at = None
                    await append_execution_event(
                        session,
                        workflow_run_id=workflow_run.id,
                        task_run_id=task_run.id,
                        event_type="TASK_CANCELLED",
                        metadata={
                            "task_key": task_run.task_key,
                            "reason": "lease_expired_after_cancellation",
                        },
                    )
                    await session.flush()
                    awaiting = await session.scalar(
                        select(func.count())
                        .select_from(TaskRun)
                        .where(
                            TaskRun.workflow_run_id == workflow_run.id,
                            TaskRun.status == TaskStatus.CANCEL_REQUESTED,
                        )
                    )
                    if awaiting == 0 and workflow_run.status == WorkflowStatus.CANCEL_REQUESTED:
                        transition_workflow(workflow_run, WorkflowStatus.CANCELLED)
                        workflow_run.finished_at = now
                        await append_execution_event(
                            session,
                            workflow_run_id=workflow_run.id,
                            event_type="WORKFLOW_CANCELLED",
                        )
                    return True
                if task_run.attempt_count < task_run.max_attempts:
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
                            "reason": "lease_expired",
                        },
                    )
                else:
                    transition_task(task_run, TaskStatus.DEAD_LETTER)
                    task_run.next_retry_at = None
                    task_run.completed_at = now
                    await append_execution_event(
                        session,
                        workflow_run_id=workflow_run.id,
                        task_run_id=task_run.id,
                        event_type="TASK_DEAD_LETTERED",
                        metadata={
                            "task_key": task_run.task_key,
                            "attempt": task_run.attempt_count,
                            "reason": "lease_expired",
                        },
                    )
                    if workflow_run.status == WorkflowStatus.RUNNING:
                        transition_workflow(workflow_run, WorkflowStatus.FAILED)
                        workflow_run.finished_at = now
                        await append_execution_event(
                            session,
                            workflow_run_id=workflow_run.id,
                            event_type="WORKFLOW_FAILED",
                            metadata={"failed_task_key": task_run.task_key},
                        )
                        await TaskExecutionService._trigger_saga_compensations(
                            session,
                            workflow_run=workflow_run,
                        )
                return True

    async def run_forever(
        self,
        *,
        poll_interval_seconds: float,
        stop_event: asyncio.Event | None = None,
    ) -> None:
        """Reconcile worker and task expiry until cooperatively stopped."""

        stopping = stop_event or asyncio.Event()
        while not stopping.is_set():
            result = await self.reap_once()
            if result.dead_workers or result.recovered_tasks:
                continue
            try:
                await asyncio.wait_for(stopping.wait(), timeout=poll_interval_seconds)
            except TimeoutError:
                pass
