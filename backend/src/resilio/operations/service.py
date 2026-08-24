"""Database-backed operations-console projections."""

from datetime import UTC, datetime, timedelta

from sqlalchemy import func, or_, select, text
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.sql.elements import ColumnElement

from resilio.db.base import Base
from resilio.db.models import TaskRun, TaskStatus, Worker, WorkerStatus, WorkflowRun, WorkflowStatus
from resilio.operations.contracts import OperationsActivityPoint, OperationsSummaryResponse


class OperationsService:
    """Build measured summaries without introducing a second source of truth."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def summary(self) -> OperationsSummaryResponse:
        """Return current counts, latency, throughput, and recent activity."""

        now = datetime.now(UTC)
        minute_ago = now - timedelta(minutes=1)
        running_workflows = await self._count(
            WorkflowRun,
            WorkflowRun.status.in_([WorkflowStatus.RUNNING, WorkflowStatus.CANCEL_REQUESTED]),
        )
        queued_tasks = await self._count(TaskRun, TaskRun.status == TaskStatus.QUEUED)
        active_workers = await self._count(Worker, Worker.status == WorkerStatus.ONLINE)
        failed_tasks = await self._count(
            TaskRun,
            TaskRun.status.in_([TaskStatus.FAILED, TaskStatus.DEAD_LETTER]),
        )
        completed_last_minute = await self._count(
            TaskRun,
            TaskRun.status == TaskStatus.SUCCEEDED,
            TaskRun.completed_at >= minute_ago,
        )
        retry_count = await self._session.scalar(
            select(func.coalesce(func.sum(func.greatest(TaskRun.attempt_count - 1, 0)), 0))
        )
        scheduling_latency = await self._session.scalar(
            text(
                """
                SELECT percentile_cont(0.95) WITHIN GROUP (
                    ORDER BY EXTRACT(EPOCH FROM (tr.queued_at - ready.ready_at)) * 1000
                )
                FROM task_runs AS tr
                JOIN LATERAL (
                    SELECT MAX(ee.timestamp) AS ready_at
                    FROM execution_events AS ee
                    WHERE ee.task_run_id = tr.id
                      AND ee.event_type = 'TASK_READY'
                      AND ee.timestamp <= tr.queued_at
                ) AS ready ON ready.ready_at IS NOT NULL
                WHERE tr.queued_at IS NOT NULL
                """
            )
        )
        total_workflows = await self._count(WorkflowRun)
        total_tasks = await self._count(TaskRun)

        return OperationsSummaryResponse(
            running_workflows=running_workflows,
            queued_tasks=queued_tasks,
            active_workers=active_workers,
            failed_tasks=failed_tasks,
            tasks_per_second=round(completed_last_minute / 60, 3),
            scheduling_latency_p95_ms=(
                round(float(scheduling_latency), 2) if scheduling_latency is not None else None
            ),
            retry_count=int(retry_count or 0),
            queue_depth=queued_tasks,
            total_workflows=total_workflows,
            total_tasks=total_tasks,
            generated_at=now,
            activity=await self._activity(now),
        )

    async def _count(self, model: type[Base], *conditions: ColumnElement[bool]) -> int:
        statement = select(func.count()).select_from(model)
        if conditions:
            statement = statement.where(*conditions)
        return int(await self._session.scalar(statement) or 0)

    async def _activity(self, now: datetime) -> list[OperationsActivityPoint]:
        bucket_seconds = 300
        current_bucket_epoch = int(now.timestamp()) // bucket_seconds * bucket_seconds
        bucket_epochs = [
            current_bucket_epoch - (11 - index) * bucket_seconds for index in range(12)
        ]
        buckets = {epoch: {"queued": 0, "completed": 0, "failed": 0} for epoch in bucket_epochs}
        cutoff = datetime.fromtimestamp(bucket_epochs[0], UTC)
        rows = (
            await self._session.execute(
                select(TaskRun.status, TaskRun.queued_at, TaskRun.completed_at).where(
                    or_(TaskRun.queued_at >= cutoff, TaskRun.completed_at >= cutoff)
                )
            )
        ).all()
        for status, queued_at, completed_at in rows:
            if queued_at is not None:
                queued_bucket = int(queued_at.timestamp()) // bucket_seconds * bucket_seconds
                if queued_bucket in buckets:
                    buckets[queued_bucket]["queued"] += 1
            if completed_at is not None:
                completed_bucket = int(completed_at.timestamp()) // bucket_seconds * bucket_seconds
                if completed_bucket in buckets:
                    buckets[completed_bucket]["completed"] += 1
                    if status in [TaskStatus.FAILED, TaskStatus.DEAD_LETTER]:
                        buckets[completed_bucket]["failed"] += 1
        return [
            OperationsActivityPoint(
                timestamp=datetime.fromtimestamp(epoch, UTC),
                **buckets[epoch],
            )
            for epoch in bucket_epochs
        ]
