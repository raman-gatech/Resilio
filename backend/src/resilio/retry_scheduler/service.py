"""Concurrent-safe activation of due task retries."""

import asyncio
from collections.abc import Callable
from datetime import UTC, datetime
from uuid import UUID

from sqlalchemy import and_, or_, select

from resilio.db.models import TaskRun, TaskStatus, WorkflowRun, WorkflowStatus
from resilio.db.session import Database
from resilio.observability.metrics import TASK_RETRIES
from resilio.workflow.events import append_execution_event
from resilio.workflow.state_machine import transition_task


class RetryScheduler:
    """Move due retry-wait tasks back to ready exactly once."""

    def __init__(
        self,
        database: Database,
        *,
        batch_size: int = 100,
        now: Callable[[], datetime] | None = None,
    ) -> None:
        if batch_size < 1:
            raise ValueError("Retry scheduler batch size must be positive")
        self._database = database
        self._batch_size = batch_size
        self._now = now or (lambda: datetime.now(UTC))

    async def activate_due_tasks(self) -> list[UUID]:
        """Atomically activate one locked batch of retries whose delay elapsed."""

        now = self._now()
        async with self._database.session() as session:
            async with session.begin():
                eligible = or_(
                    and_(
                        WorkflowRun.status == WorkflowStatus.RUNNING,
                        TaskRun.is_compensation.is_(False),
                    ),
                    and_(
                        WorkflowRun.status == WorkflowStatus.FAILED,
                        TaskRun.is_compensation.is_(True),
                    ),
                )
                candidates = (
                    await session.execute(
                        select(TaskRun.id, TaskRun.workflow_run_id)
                        .join(WorkflowRun, WorkflowRun.id == TaskRun.workflow_run_id)
                        .where(
                            TaskRun.status == TaskStatus.RETRY_WAIT,
                            TaskRun.next_retry_at <= now,
                            eligible,
                        )
                        .order_by(TaskRun.next_retry_at, TaskRun.id)
                        .limit(self._batch_size)
                    )
                ).all()
                if not candidates:
                    return []
                # All event-producing paths lock workflow before task. Recheck
                # eligibility after these locks, since failure can race a retry.
                workflow_ids = {candidate.workflow_run_id for candidate in candidates}
                await session.scalars(
                    select(WorkflowRun)
                    .where(WorkflowRun.id.in_(workflow_ids))
                    .order_by(WorkflowRun.id)
                    .with_for_update()
                )
                task_runs = list(
                    (
                        await session.scalars(
                            select(TaskRun)
                            .join(WorkflowRun, WorkflowRun.id == TaskRun.workflow_run_id)
                            .where(
                                TaskRun.id.in_([candidate.id for candidate in candidates]),
                                TaskRun.status == TaskStatus.RETRY_WAIT,
                                TaskRun.next_retry_at <= now,
                                eligible,
                            )
                            .order_by(TaskRun.next_retry_at, TaskRun.id)
                            .with_for_update(skip_locked=True, of=TaskRun)
                        )
                    ).all()
                )
                for task_run in task_runs:
                    transition_task(task_run, TaskStatus.READY)
                    task_run.next_retry_at = None
                    task_run.queued_at = None
                    task_run.started_at = None
                    await append_execution_event(
                        session,
                        workflow_run_id=task_run.workflow_run_id,
                        task_run_id=task_run.id,
                        event_type="TASK_READY",
                        metadata={"task_key": task_run.task_key, "reason": "retry_due"},
                    )
            activated = [task_run.id for task_run in task_runs]
            if activated:
                TASK_RETRIES.inc(len(activated))
            return activated

    async def run_forever(
        self,
        *,
        poll_interval_seconds: float,
        stop_event: asyncio.Event | None = None,
    ) -> None:
        """Activate retries until cancelled or cooperatively stopped."""

        stopping = stop_event or asyncio.Event()
        while not stopping.is_set():
            activated = await self.activate_due_tasks()
            if activated:
                continue
            try:
                await asyncio.wait_for(stopping.wait(), timeout=poll_interval_seconds)
            except TimeoutError:
                pass
