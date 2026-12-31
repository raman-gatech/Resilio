"""Fair, quota-aware transactional READY-to-QUEUED scheduling."""

import asyncio
import logging
from collections.abc import Callable
from datetime import UTC, datetime
from uuid import UUID, uuid4

from sqlalchemy import func, select, text

from resilio.db.models import (
    ExecutionEvent,
    OutboxEvent,
    TaskRun,
    TaskStatus,
    TenantQuota,
    WorkflowRun,
    WorkflowSchedule,
    WorkflowStatus,
)
from resilio.db.session import Database
from resilio.observability.logging import log_event
from resilio.observability.metrics import TASKS_SCHEDULED, WORKFLOWS_SUBMITTED
from resilio.observability.tracing import capture_trace_context, start_span
from resilio.workflow.contracts import WorkflowRunCreate
from resilio.workflow.cron import parse_cron
from resilio.workflow.errors import SubmissionOverloadedError
from resilio.workflow.service import WorkflowService
from resilio.workflow.state_machine import transition_task

logger = logging.getLogger(__name__)


class Scheduler:
    """Schedule eligible tasks with aging, tenant fairness, and queue quotas."""

    def __init__(
        self,
        database: Database,
        *,
        batch_size: int = 100,
        priority_aging_seconds: float = 60,
        now: Callable[[], datetime] | None = None,
    ) -> None:
        if batch_size < 1:
            raise ValueError("Scheduler batch size must be positive")
        if priority_aging_seconds <= 0:
            raise ValueError("Priority aging interval must be positive")
        self._database = database
        self._batch_size = batch_size
        self._priority_aging_seconds = priority_aging_seconds
        self._now = now or (lambda: datetime.now(UTC))

    async def schedule_ready_tasks(self) -> list[UUID]:
        """Schedule a fair candidate batch, revalidating every task under locks."""

        now = self._now()
        candidates = await self._ranked_candidates(now)
        scheduled = await self._schedule_candidates(candidates, now)
        if scheduled:
            TASKS_SCHEDULED.inc(len(scheduled))
        return scheduled

    async def _ranked_candidates(self, now: datetime) -> list[UUID]:
        candidate_limit = self._batch_size * 4
        statement = text(
            """
            WITH eligible AS (
                SELECT
                    tr.id,
                    tr.created_at,
                    tq.last_scheduled_at,
                    tr.priority + CAST(
                        FLOOR(EXTRACT(EPOCH FROM (:now - tr.created_at)) / :aging)
                        AS INTEGER
                    ) AS effective_priority,
                    ROW_NUMBER() OVER (
                        PARTITION BY wr.tenant_id
                        ORDER BY
                            tr.priority + CAST(
                                FLOOR(EXTRACT(EPOCH FROM (:now - tr.created_at)) / :aging)
                                AS INTEGER
                            ) DESC,
                            tr.created_at,
                            tr.id
                    ) AS tenant_rank
                FROM task_runs AS tr
                JOIN workflow_runs AS wr ON wr.id = tr.workflow_run_id
                JOIN tenant_quotas AS tq ON tq.tenant_id = wr.tenant_id
                WHERE tr.status = 'READY'
                  AND (
                      (wr.status = 'RUNNING' AND NOT tr.is_compensation)
                      OR (wr.status = 'FAILED' AND tr.is_compensation)
                  )
            )
            SELECT id
            FROM eligible
            ORDER BY
                tenant_rank,
                last_scheduled_at ASC NULLS FIRST,
                effective_priority DESC,
                created_at,
                id
            LIMIT :candidate_limit
            """
        )
        async with self._database.session() as session:
            rows = (
                await session.execute(
                    statement,
                    {
                        "now": now,
                        "aging": self._priority_aging_seconds,
                        "candidate_limit": candidate_limit,
                    },
                )
            ).all()
        return [row.id for row in rows]

    async def _schedule_candidates(
        self,
        candidate_ids: list[UUID],
        now: datetime,
    ) -> list[UUID]:
        """Lock and persist one candidate batch in a single transaction."""

        if not candidate_ids:
            return []
        async with self._database.session() as session:
            async with session.begin():
                identities = (
                    await session.execute(
                        select(TaskRun.id, TaskRun.workflow_run_id).where(
                            TaskRun.id.in_(candidate_ids)
                        )
                    )
                ).all()
                workflow_ids = sorted({identity.workflow_run_id for identity in identities})
                workflows = {
                    workflow.id: workflow
                    for workflow in (
                        await session.scalars(
                            select(WorkflowRun)
                            .where(WorkflowRun.id.in_(workflow_ids))
                            .order_by(WorkflowRun.id)
                            .with_for_update()
                        )
                    ).all()
                }
                active_workflow_ids = {
                    workflow_id
                    for workflow_id, workflow in workflows.items()
                    if workflow.status in {WorkflowStatus.RUNNING, WorkflowStatus.FAILED}
                }
                if not active_workflow_ids:
                    return []
                task_runs = {
                    task_run.id: task_run
                    for task_run in (
                        await session.scalars(
                            select(TaskRun)
                            .where(
                                TaskRun.id.in_(candidate_ids),
                                TaskRun.workflow_run_id.in_(active_workflow_ids),
                                TaskRun.status == TaskStatus.READY,
                            )
                            .with_for_update(skip_locked=True)
                        )
                    ).all()
                    if (
                        (
                            workflows[task_run.workflow_run_id].status == WorkflowStatus.RUNNING
                            and not task_run.is_compensation
                        )
                        or (
                            workflows[task_run.workflow_run_id].status == WorkflowStatus.FAILED
                            and task_run.is_compensation
                        )
                    )
                }
                tenant_ids = sorted(
                    {
                        workflows[task_run.workflow_run_id].tenant_id
                        for task_run in task_runs.values()
                    }
                )
                quotas = {
                    quota.tenant_id: quota
                    for quota in (
                        await session.scalars(
                            select(TenantQuota)
                            .where(TenantQuota.tenant_id.in_(tenant_ids))
                            .order_by(TenantQuota.tenant_id)
                            .with_for_update()
                        )
                    ).all()
                }
                queued_rows = (
                    await session.execute(
                        select(WorkflowRun.tenant_id, func.count())
                        .select_from(TaskRun)
                        .join(WorkflowRun, WorkflowRun.id == TaskRun.workflow_run_id)
                        .where(
                            WorkflowRun.tenant_id.in_(tenant_ids),
                            TaskRun.status == TaskStatus.QUEUED,
                        )
                        .group_by(WorkflowRun.tenant_id)
                    )
                ).all()
                queued_counts: dict[UUID, int] = {
                    tenant_id: int(count) for tenant_id, count in queued_rows
                }
                scheduled: list[UUID] = []
                for task_run_id in candidate_ids:
                    if len(scheduled) >= self._batch_size:
                        break
                    task_run = task_runs.get(task_run_id)
                    if task_run is None:
                        continue
                    workflow_run = workflows[task_run.workflow_run_id]
                    tenant_id = workflow_run.tenant_id
                    quota = quotas.get(tenant_id)
                    if quota is None:
                        raise RuntimeError(f"Tenant quota '{tenant_id}' was not found")
                    if queued_counts.get(tenant_id, 0) >= quota.max_queued_tasks:
                        continue
                    with start_span(
                        "scheduler.schedule_task",
                        carrier=workflow_run.trace_context,
                        attributes={
                            "resilio.workflow_run_id": str(workflow_run.id),
                            "resilio.task_run_id": str(task_run_id),
                        },
                    ):
                        transition_task(task_run, TaskStatus.QUEUED)
                        task_run.queued_at = now
                        quota.last_scheduled_at = now
                        queued_counts[tenant_id] = queued_counts.get(tenant_id, 0) + 1
                        execution_event = ExecutionEvent(
                            id=uuid4(),
                            workflow_run_id=task_run.workflow_run_id,
                            task_run_id=task_run.id,
                            sequence=workflow_run.next_event_sequence,
                            event_type="TASK_QUEUED",
                            metadata_={"task_key": task_run.task_key},
                        )
                        workflow_run.next_event_sequence += 1
                        session.add(execution_event)
                        session.add(
                            OutboxEvent(
                                execution_event_id=execution_event.id,
                                workflow_run_id=task_run.workflow_run_id,
                                task_run_id=task_run.id,
                                event_type="TASK_DISPATCH",
                                payload={
                                    "task_run_id": str(task_run.id),
                                    "trace_context": capture_trace_context(),
                                },
                                publication_attempts=0,
                            )
                        )
                        log_event(
                            logger,
                            "task_scheduled",
                            workflow_run_id=str(workflow_run.id),
                            task_run_id=str(task_run.id),
                            tenant_id=str(workflow_run.tenant_id),
                        )
                        scheduled.append(task_run.id)
                return scheduled

    async def trigger_due_schedules(self) -> list[UUID]:
        """Fire due cron schedules and advance their next_run_at atomically."""

        now = self._now()
        async with self._database.session() as session:
            due_ids = list(
                (
                    await session.scalars(
                        select(WorkflowSchedule.id)
                        .where(
                            WorkflowSchedule.enabled.is_(True),
                            WorkflowSchedule.next_run_at <= now,
                        )
                        .order_by(WorkflowSchedule.next_run_at.asc(), WorkflowSchedule.id.asc())
                        .limit(self._batch_size)
                    )
                ).all()
            )
        triggered_runs: list[UUID] = []
        for schedule_id in due_ids:
            run_id = await self._trigger_one_schedule(schedule_id, now)
            if run_id is not None:
                triggered_runs.append(run_id)
        if triggered_runs:
            WORKFLOWS_SUBMITTED.inc(len(triggered_runs))
        return triggered_runs

    async def _trigger_one_schedule(
        self,
        schedule_id: UUID,
        now: datetime,
    ) -> UUID | None:
        async with self._database.session() as session:
            async with session.begin():
                schedule = await session.get(
                    WorkflowSchedule,
                    schedule_id,
                    with_for_update=True,
                )
                if schedule is None or not schedule.enabled or schedule.next_run_at > now:
                    return None
                spec = parse_cron(schedule.cron_expression)
                service = WorkflowService(session)
                try:
                    await service._ensure_tenant_quota(schedule.tenant_id)
                    workflow_run = await service._materialize_run(
                        WorkflowRunCreate(
                            workflow_definition_id=schedule.workflow_definition_id,
                            tenant_id=schedule.tenant_id,
                            input=schedule.input_data.copy(),
                        ),
                        now=now,
                        trace_context=capture_trace_context(),
                    )
                except SubmissionOverloadedError:
                    return None
                schedule.last_run_at = now
                schedule.last_workflow_run_id = workflow_run.id
                schedule.next_run_at = spec.next_run_after(max(now, schedule.next_run_at))
                await session.flush()
                return workflow_run.id

    async def run_forever(
        self,
        *,
        poll_interval_seconds: float,
        stop_event: asyncio.Event | None = None,
    ) -> None:
        """Poll until cancelled or an optional cooperative stop is requested."""

        stopping = stop_event or asyncio.Event()
        while not stopping.is_set():
            triggered = await self.trigger_due_schedules()
            scheduled = await self.schedule_ready_tasks()
            if triggered or scheduled:
                continue
            try:
                await asyncio.wait_for(stopping.wait(), timeout=poll_interval_seconds)
            except TimeoutError:
                pass
