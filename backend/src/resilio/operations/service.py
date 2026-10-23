"""Database-backed operations-console projections."""

from datetime import UTC, datetime, timedelta
from uuid import NAMESPACE_DNS, UUID, uuid5

from sqlalchemy import func, or_, select, text
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.sql.elements import ColumnElement

from resilio.db.base import Base
from resilio.db.models import (
    TaskRun,
    TaskStatus,
    Worker,
    WorkerStatus,
    WorkflowDefinition,
    WorkflowRun,
    WorkflowStatus,
)
from resilio.operations.contracts import (
    DemoBurstRequest,
    DemoBurstResponse,
    OperationsActivityPoint,
    OperationsSummaryResponse,
)
from resilio.workflow.contracts import (
    TaskDefinitionCreate,
    WorkflowDefinitionCreate,
    WorkflowRunCreate,
)
from resilio.workflow.service import WorkflowService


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

    async def trigger_demo_burst(self, payload: DemoBurstRequest) -> DemoBurstResponse:
        """Materialize a multi-tenant burst of realistic DAG, fan-out, and saga workflows."""

        templates = [
            WorkflowDefinitionCreate(
                name="order_fulfillment_dag",
                description="Diamond order fulfillment DAG with parallel inventory and payment",
                tasks=[
                    TaskDefinitionCreate(
                        task_key="validate_order",
                        handler="echo",
                        priority=5,
                    ),
                    TaskDefinitionCreate(
                        task_key="reserve_inventory",
                        handler="sleep",
                        compensation_handler="echo",
                        depends_on=["validate_order"],
                        configuration={"seconds": 0.05},
                        priority=5,
                    ),
                    TaskDefinitionCreate(
                        task_key="authorize_payment",
                        handler="sleep",
                        compensation_handler="echo",
                        depends_on=["validate_order"],
                        configuration={"seconds": 0.05},
                        priority=5,
                    ),
                    TaskDefinitionCreate(
                        task_key="dispatch_shipment",
                        handler="noop",
                        depends_on=["reserve_inventory", "authorize_payment"],
                        priority=5,
                    ),
                ],
            ),
            WorkflowDefinitionCreate(
                name="ml_feature_fanout",
                description="Runtime dynamic fan-out across parallel feature extraction shards",
                tasks=[
                    TaskDefinitionCreate(
                        task_key="partition_dataset",
                        handler="fanout",
                        configuration={
                            "tasks": [
                                {"id": "shard_us", "handler": "echo", "input": {"region": "us"}},
                                {"id": "shard_eu", "handler": "echo", "input": {"region": "eu"}},
                                {
                                    "id": "shard_apac",
                                    "handler": "echo",
                                    "input": {"region": "apac"},
                                },
                            ]
                        },
                        priority=3,
                    )
                ],
            ),
            WorkflowDefinitionCreate(
                name="settlement_reconciliation",
                description="Ledger verification and settlement pipeline with compensation hooks",
                tasks=[
                    TaskDefinitionCreate(
                        task_key="snapshot_ledger",
                        handler="echo",
                        compensation_handler="noop",
                        priority=4,
                    ),
                    TaskDefinitionCreate(
                        task_key="reconcile_balances",
                        handler="sleep",
                        depends_on=["snapshot_ledger"],
                        configuration={"seconds": 0.05},
                        priority=4,
                    ),
                    TaskDefinitionCreate(
                        task_key="emit_audit_digest",
                        handler="noop",
                        depends_on=["reconcile_balances"],
                        priority=4,
                    ),
                ],
            ),
        ]

        workflow_service = WorkflowService(self._session)
        definition_ids: list[tuple[UUID, int]] = []
        for template in templates:
            async with self._session.begin():
                existing = await self._session.scalar(
                    select(WorkflowDefinition)
                    .where(WorkflowDefinition.name == template.name)
                    .order_by(WorkflowDefinition.version.desc())
                    .limit(1)
                )
                existing_id = existing.id if existing is not None else None
            if existing_id is not None:
                definition_ids.append((existing_id, len(template.tasks)))
            else:
                created = await workflow_service.create_definition(template)
                definition_ids.append((created.id, len(created.tasks)))

        tenants = [
            uuid5(NAMESPACE_DNS, "tenant-alpha.resilio.internal"),
            uuid5(NAMESPACE_DNS, "tenant-beta.resilio.internal"),
            uuid5(NAMESPACE_DNS, "tenant-gamma.resilio.internal"),
        ]
        run_ids: list[UUID] = []
        total_tasks = 0
        for index in range(payload.runs_per_template):
            for template_idx, (definition_id, task_count) in enumerate(definition_ids):
                tenant_id = tenants[(index + template_idx) % len(tenants)]
                run = await workflow_service.start_run(
                    WorkflowRunCreate(
                        workflow_definition_id=definition_id,
                        tenant_id=tenant_id,
                        input={
                            "demo_batch": index + 1,
                            "triggered_at": datetime.now(UTC).isoformat(),
                        },
                    )
                )
                run_ids.append(run.workflow_run_id)
                total_tasks += task_count

        return DemoBurstResponse(
            workflow_runs_created=len(run_ids),
            total_tasks_created=total_tasks,
            workflow_run_ids=run_ids,
        )
