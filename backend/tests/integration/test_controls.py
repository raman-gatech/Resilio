import asyncio
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

import pytest
from asgi_lifespan import LifespanManager
from httpx import ASGITransport, AsyncClient
from redis.asyncio import Redis
from sqlalchemy import func, select

from resilio.config import Settings
from resilio.db.models import (
    AttemptStatus,
    ExecutionEvent,
    SubmissionIdempotency,
    TaskAttempt,
    TaskRun,
    TaskStatus,
    WorkflowRun,
    WorkflowStatus,
)
from resilio.db.session import Database
from resilio.dispatcher import OutboxDispatcher
from resilio.main import create_app
from resilio.readiness import ReadinessResult
from resilio.reaper import LeaseReaper
from resilio.scheduler import Scheduler
from resilio.worker.contracts import WorkerRegistrationRequest
from resilio.worker.handlers import HandlerContext, HandlerRegistry
from resilio.worker.queue import RedisTaskQueue
from resilio.worker.registry import WorkerRegistry
from resilio.worker.runtime import DistributedWorker
from resilio.workflow.contracts import (
    TaskDefinitionCreate,
    TenantQuotaUpdate,
    WorkflowDefinitionCreate,
    WorkflowRunCreate,
)
from resilio.workflow.errors import WorkflowCancellationConflictError
from resilio.workflow.execution import TaskExecutionService, TenantCapacityError
from resilio.workflow.service import WorkflowService

pytestmark = pytest.mark.integration


@dataclass
class ReadyDependencies:
    async def start(self) -> None:
        pass

    async def stop(self) -> None:
        pass

    async def check(self) -> ReadinessResult:
        return ReadinessResult(
            ready=True,
            dependencies={"postgresql": "up", "redis": "up"},
        )


async def create_definition(
    database: Database,
    *,
    name: str,
    tasks: Sequence[TaskDefinitionCreate],
) -> UUID:
    async with database.session() as session:
        definition = await WorkflowService(session).create_definition(
            WorkflowDefinitionCreate(name=name, tasks=list(tasks))
        )
    return definition.id


async def create_run(
    database: Database,
    *,
    definition_id: UUID,
    tenant_id: UUID,
    input_data: dict[str, object] | None = None,
) -> UUID:
    async with database.session() as session:
        run = await WorkflowService(session).start_run(
            WorkflowRunCreate(
                workflow_definition_id=definition_id,
                tenant_id=tenant_id,
                input=input_data or {},
            )
        )
    return run.workflow_run_id


async def task_ids(database: Database, workflow_run_id: UUID) -> dict[str, UUID]:
    async with database.session() as session:
        rows = (
            await session.execute(
                select(TaskRun.task_key, TaskRun.id).where(
                    TaskRun.workflow_run_id == workflow_run_id
                )
            )
        ).all()
    return {task_key: task_run_id for task_key, task_run_id in rows}


async def set_quota(
    database: Database,
    tenant_id: UUID,
    *,
    running: int,
    queued: int,
) -> None:
    async with database.session() as session:
        await WorkflowService(session).upsert_tenant_quota(
            tenant_id,
            TenantQuotaUpdate(
                max_running_tasks=running,
                max_queued_tasks=queued,
            ),
        )


async def test_concurrent_idempotent_submission_creates_one_run_and_detects_conflict(
    database: Database,
) -> None:
    tenant_id = uuid4()
    application = create_app(database=database, readiness=ReadyDependencies())
    async with LifespanManager(application):
        async with AsyncClient(
            transport=ASGITransport(app=application),
            base_url="http://test",
        ) as client:
            definition = await client.post(
                "/v1/workflow-definitions",
                json={"name": "idempotent", "tasks": [{"id": "only", "handler": "noop"}]},
            )
            payload = {
                "workflow_definition_id": definition.json()["id"],
                "tenant_id": str(tenant_id),
                "input": {"order_id": "order-1"},
            }
            first, second = await asyncio.gather(
                client.post(
                    "/v1/workflow-runs",
                    json=payload,
                    headers={"Idempotency-Key": "order-1"},
                ),
                client.post(
                    "/v1/workflow-runs",
                    json=payload,
                    headers={"Idempotency-Key": "order-1"},
                ),
            )
            changed = payload | {"input": {"order_id": "different"}}
            conflict = await client.post(
                "/v1/workflow-runs",
                json=changed,
                headers={"Idempotency-Key": "order-1"},
            )
            other_tenant = await client.post(
                "/v1/workflow-runs",
                json=payload | {"tenant_id": str(uuid4())},
                headers={"Idempotency-Key": "order-1"},
            )

    assert first.status_code == second.status_code == 201
    assert first.json()["workflow_run_id"] == second.json()["workflow_run_id"]
    assert conflict.status_code == 409
    assert conflict.json()["detail"]["code"] == "idempotency_conflict"
    assert other_tenant.status_code == 201
    async with database.session() as session:
        assert await session.scalar(select(func.count()).select_from(WorkflowRun)) == 2
        assert await session.scalar(select(func.count()).select_from(SubmissionIdempotency)) == 2


async def test_concurrent_submission_backpressure_admits_only_safe_capacity(
    database: Database,
) -> None:
    settings = Settings(global_active_task_limit=3)
    application = create_app(
        database=database,
        readiness=ReadyDependencies(),
        settings=settings,
    )
    async with LifespanManager(application):
        async with AsyncClient(
            transport=ASGITransport(app=application),
            base_url="http://test",
        ) as client:
            definition = await client.post(
                "/v1/workflow-definitions",
                json={
                    "name": "backpressure",
                    "tasks": [
                        {"id": "left", "handler": "noop"},
                        {"id": "right", "handler": "noop"},
                    ],
                },
            )
            payload = {
                "workflow_definition_id": definition.json()["id"],
                "input": {},
            }
            responses = await asyncio.gather(
                client.post(
                    "/v1/workflow-runs",
                    json=payload | {"tenant_id": str(uuid4())},
                ),
                client.post(
                    "/v1/workflow-runs",
                    json=payload | {"tenant_id": str(uuid4())},
                ),
            )

    assert sorted(response.status_code for response in responses) == [201, 429]
    rejected = next(response for response in responses if response.status_code == 429)
    assert rejected.headers["retry-after"] == "1"
    assert rejected.json()["detail"]["code"] == "submission_overloaded"
    async with database.session() as session:
        assert await session.scalar(select(func.count()).select_from(WorkflowRun)) == 1
        assert await session.scalar(select(func.count()).select_from(TaskRun)) == 2


async def test_cancellation_closes_nonrunning_graph_immediately(database: Database) -> None:
    definition_id = await create_definition(
        database,
        name="cancel_nonrunning",
        tasks=[
            TaskDefinitionCreate(task_key="root", handler="noop"),
            TaskDefinitionCreate(task_key="child", handler="noop", depends_on=["root"]),
        ],
    )
    workflow_run_id = await create_run(
        database,
        definition_id=definition_id,
        tenant_id=uuid4(),
    )

    application = create_app(database=database, readiness=ReadyDependencies())
    async with LifespanManager(application):
        async with AsyncClient(
            transport=ASGITransport(app=application),
            base_url="http://test",
        ) as client:
            response = await client.post(f"/v1/workflow-runs/{workflow_run_id}/cancel")
            repeated = await client.post(f"/v1/workflow-runs/{workflow_run_id}/cancel")

    assert response.status_code == 200
    assert response.json()["status"] == "CANCELLED"
    assert repeated.json() == response.json()
    async with database.session() as session:
        statuses = set(
            (
                await session.scalars(
                    select(TaskRun.status).where(TaskRun.workflow_run_id == workflow_run_id)
                )
            ).all()
        )
        events = list(
            (
                await session.scalars(
                    select(ExecutionEvent.event_type)
                    .where(ExecutionEvent.workflow_run_id == workflow_run_id)
                    .order_by(ExecutionEvent.sequence)
                )
            ).all()
        )
    assert statuses == {TaskStatus.CANCELLED}
    assert events[-1] == "WORKFLOW_CANCELLED"
    assert events.count("TASK_CANCELLED") == 2


async def test_completion_cancellation_race_has_one_commit_order_outcome(
    database: Database,
) -> None:
    definition_id = await create_definition(
        database,
        name="cancel_race",
        tasks=[TaskDefinitionCreate(task_key="only", handler="noop")],
    )
    workflow_run_id = await create_run(
        database,
        definition_id=definition_id,
        tenant_id=uuid4(),
    )
    [task_run_id] = await Scheduler(database).schedule_ready_tasks()
    await TaskExecutionService(database).claim_task(task_run_id)

    async def cancel() -> object:
        async with database.session() as session:
            return await WorkflowService(session).cancel_run(workflow_run_id)

    outcomes = await asyncio.gather(
        TaskExecutionService(database).complete_task(task_run_id),
        cancel(),
        return_exceptions=True,
    )

    async with database.session() as session:
        workflow = await session.get(WorkflowRun, workflow_run_id)
        task = await session.get(TaskRun, task_run_id)
        terminal_events = list(
            (
                await session.scalars(
                    select(ExecutionEvent.event_type).where(
                        ExecutionEvent.workflow_run_id == workflow_run_id,
                        ExecutionEvent.event_type.in_(["WORKFLOW_SUCCEEDED", "WORKFLOW_CANCELLED"]),
                    )
                )
            ).all()
        )
    assert workflow is not None and task is not None
    assert (workflow.status, task.status) in {
        (WorkflowStatus.SUCCEEDED, TaskStatus.SUCCEEDED),
        (WorkflowStatus.CANCELLED, TaskStatus.CANCELLED),
    }
    assert len(terminal_events) == 1
    if workflow.status == WorkflowStatus.SUCCEEDED:
        assert any(isinstance(outcome, WorkflowCancellationConflictError) for outcome in outcomes)


async def test_worker_cooperatively_cancels_running_handler(
    database: Database,
    redis_client: Redis,
) -> None:
    handler_started = asyncio.Event()

    async def long_running(_: HandlerContext) -> None:
        handler_started.set()
        await asyncio.Event().wait()

    handlers = HandlerRegistry()
    handlers.register("long-running", long_running)
    definition_id = await create_definition(
        database,
        name="cooperative_cancel",
        tasks=[TaskDefinitionCreate(task_key="only", handler="long-running")],
    )
    workflow_run_id = await create_run(
        database,
        definition_id=definition_id,
        tenant_id=uuid4(),
    )
    await Scheduler(database).schedule_ready_tasks()
    task_queue = RedisTaskQueue(
        redis_client,
        stream="test:control-tasks",
        group="control-workers",
    )
    await task_queue.ensure_group()
    await OutboxDispatcher(database, task_queue).dispatch_once()
    worker = DistributedWorker(
        database,
        task_queue,
        handlers,
        worker_id=uuid4(),
        hostname="cancellation-worker",
        capacity=1,
        poll_block_ms=20,
        lease_duration_seconds=1,
        lease_heartbeat_seconds=0.1,
        worker_heartbeat_seconds=1,
    )
    await worker.start()
    execution = asyncio.create_task(worker.run_once())
    await asyncio.wait_for(handler_started.wait(), timeout=1)
    async with database.session() as session:
        requested = await WorkflowService(session).cancel_run(workflow_run_id)
    result = await asyncio.wait_for(execution, timeout=1)

    assert requested.status == WorkflowStatus.CANCEL_REQUESTED
    assert result.executed == 1
    async with database.session() as session:
        workflow = await session.get(WorkflowRun, workflow_run_id)
        task = await session.scalar(
            select(TaskRun).where(TaskRun.workflow_run_id == workflow_run_id)
        )
        attempt = (
            await session.scalar(select(TaskAttempt).where(TaskAttempt.task_run_id == task.id))
            if task is not None
            else None
        )
    assert workflow is not None and workflow.status == WorkflowStatus.CANCELLED
    assert task is not None and task.status == TaskStatus.CANCELLED
    assert attempt is not None and attempt.status == AttemptStatus.CANCELLED
    assert await task_queue.pending_count() == 0


async def test_expired_cancelled_lease_finishes_without_retry(database: Database) -> None:
    def clock() -> datetime:
        return datetime(2040, 1, 1, tzinfo=UTC)

    tenant_id = uuid4()
    definition_id = await create_definition(
        database,
        name="cancel_expired_lease",
        tasks=[TaskDefinitionCreate(task_key="only", handler="noop")],
    )
    workflow_run_id = await create_run(
        database,
        definition_id=definition_id,
        tenant_id=tenant_id,
    )
    [task_run_id] = await Scheduler(database).schedule_ready_tasks()
    worker_id = uuid4()
    await WorkerRegistry(database, now=clock).register(
        WorkerRegistrationRequest(
            worker_id=worker_id,
            hostname="cancel-expiry-worker",
            capacity=1,
        )
    )
    await TaskExecutionService(
        database,
        lease_duration_seconds=1,
        now=clock,
    ).claim_task(task_run_id, worker_id=worker_id)
    async with database.session() as session:
        await WorkflowService(session).cancel_run(workflow_run_id)

    def expired_clock() -> datetime:
        return datetime(2040, 1, 1, 0, 0, 2, tzinfo=UTC)

    result = await LeaseReaper(
        database,
        worker_dead_after_seconds=100,
        now=expired_clock,
    ).reap_once()

    assert result.recovered_tasks == 1
    async with database.session() as session:
        workflow = await session.get(WorkflowRun, workflow_run_id)
        task = await session.get(TaskRun, task_run_id)
        attempt = await session.scalar(
            select(TaskAttempt).where(TaskAttempt.task_run_id == task_run_id)
        )
    assert workflow is not None and workflow.status == WorkflowStatus.CANCELLED
    assert task is not None and task.status == TaskStatus.CANCELLED
    assert attempt is not None and attempt.status == AttemptStatus.ABANDONED
    assert attempt.retryable is False


async def test_tenant_running_and_queued_limits_are_isolated(database: Database) -> None:
    tenant_a = uuid4()
    tenant_b = uuid4()
    definition_id = await create_definition(
        database,
        name="tenant_limits",
        tasks=[
            TaskDefinitionCreate(task_key="one", handler="noop"),
            TaskDefinitionCreate(task_key="two", handler="noop"),
            TaskDefinitionCreate(task_key="three", handler="noop"),
        ],
    )
    run_a = await create_run(database, definition_id=definition_id, tenant_id=tenant_a)
    run_b = await create_run(database, definition_id=definition_id, tenant_id=tenant_b)
    await set_quota(database, tenant_a, running=1, queued=1)
    await set_quota(database, tenant_b, running=2, queued=2)

    scheduled = await Scheduler(database, batch_size=10).schedule_ready_tasks()

    async with database.session() as session:
        scheduled_tenants = list(
            (
                await session.scalars(
                    select(WorkflowRun.tenant_id)
                    .join(TaskRun, TaskRun.workflow_run_id == WorkflowRun.id)
                    .where(TaskRun.id.in_(scheduled))
                )
            ).all()
        )
    assert scheduled_tenants.count(tenant_a) == 1
    assert scheduled_tenants.count(tenant_b) == 2

    ids_a = await task_ids(database, run_a)
    queued_a = next(task_id for task_id in scheduled if task_id in ids_a.values())
    unscheduled_a = next(task_id for task_id in ids_a.values() if task_id != queued_a)
    await TaskExecutionService(database).claim_task(queued_a)
    with pytest.raises(TenantCapacityError):
        await TaskExecutionService(database).claim_task(unscheduled_a)

    ids_b = await task_ids(database, run_b)
    queued_b = [task_id for task_id in scheduled if task_id in ids_b.values()]
    await asyncio.gather(
        *(TaskExecutionService(database).claim_task(task_id) for task_id in queued_b)
    )


async def test_scheduler_rotates_tenants_and_ages_priority(database: Database) -> None:
    tenant_a = uuid4()
    tenant_b = uuid4()
    definition_a = await create_definition(
        database,
        name="fair_high",
        tasks=[
            TaskDefinitionCreate(task_key="a1", handler="noop", priority=200),
            TaskDefinitionCreate(task_key="a2", handler="noop", priority=200),
        ],
    )
    definition_b = await create_definition(
        database,
        name="fair_low",
        tasks=[TaskDefinitionCreate(task_key="b1", handler="noop", priority=0)],
    )
    run_a = await create_run(database, definition_id=definition_a, tenant_id=tenant_a)
    run_b = await create_run(database, definition_id=definition_b, tenant_id=tenant_b)
    scheduler = Scheduler(database, batch_size=1)

    first = await scheduler.schedule_ready_tasks()
    second = await scheduler.schedule_ready_tasks()

    assert first[0] in (await task_ids(database, run_a)).values()
    assert second[0] in (await task_ids(database, run_b)).values()

    tenant_c = uuid4()
    definition_c = await create_definition(
        database,
        name="priority_aging",
        tasks=[
            TaskDefinitionCreate(task_key="new_high", handler="noop", priority=100),
            TaskDefinitionCreate(task_key="old_low", handler="noop", priority=0),
        ],
    )
    run_c = await create_run(database, definition_id=definition_c, tenant_id=tenant_c)
    ids_c = await task_ids(database, run_c)
    now = datetime(2035, 1, 1, tzinfo=UTC)
    async with database.session() as session:
        async with session.begin():
            high = await session.get(TaskRun, ids_c["new_high"])
            low = await session.get(TaskRun, ids_c["old_low"])
            assert high is not None and low is not None
            high.created_at = now
            low.created_at = now - timedelta(seconds=200)
    aged = await Scheduler(
        database,
        batch_size=1,
        priority_aging_seconds=1,
        now=lambda: now,
    ).schedule_ready_tasks()
    assert aged == [ids_c["old_low"]]


async def test_scheduler_preserves_priority_and_fifo_within_tenant(
    database: Database,
) -> None:
    tenant_id = uuid4()
    definition_id = await create_definition(
        database,
        name="priority_fifo",
        tasks=[
            TaskDefinitionCreate(task_key="high", handler="noop", priority=100),
            TaskDefinitionCreate(task_key="fifo_old", handler="noop", priority=50),
            TaskDefinitionCreate(task_key="fifo_new", handler="noop", priority=50),
            TaskDefinitionCreate(task_key="low", handler="noop", priority=0),
        ],
    )
    workflow_run_id = await create_run(
        database,
        definition_id=definition_id,
        tenant_id=tenant_id,
    )
    ids = await task_ids(database, workflow_run_id)
    now = datetime(2035, 1, 1, tzinfo=UTC)
    async with database.session() as session:
        async with session.begin():
            for task_key, age_seconds in {
                "high": 0,
                "fifo_old": 2,
                "fifo_new": 1,
                "low": 0,
            }.items():
                task = await session.get(TaskRun, ids[task_key])
                assert task is not None
                task.created_at = now - timedelta(seconds=age_seconds)
    scheduler = Scheduler(
        database,
        batch_size=1,
        priority_aging_seconds=10_000,
        now=lambda: now,
    )

    order = [(await scheduler.schedule_ready_tasks())[0] for _ in range(4)]

    assert order == [ids["high"], ids["fifo_old"], ids["fifo_new"], ids["low"]]


async def test_tenant_quota_internal_api_round_trip(database: Database) -> None:
    tenant_id = uuid4()
    application = create_app(database=database, readiness=ReadyDependencies())
    async with LifespanManager(application):
        async with AsyncClient(
            transport=ASGITransport(app=application),
            base_url="http://test",
        ) as client:
            updated = await client.put(
                f"/internal/tenant-quotas/{tenant_id}",
                json={"max_running_tasks": 7, "max_queued_tasks": 11},
            )
            fetched = await client.get(f"/internal/tenant-quotas/{tenant_id}")

    assert updated.status_code == 200
    assert fetched.json() == updated.json()
    assert fetched.json()["tenant_id"] == str(tenant_id)
    assert fetched.json()["max_running_tasks"] == 7
    assert fetched.json()["max_queued_tasks"] == 11


async def test_handler_receives_logical_and_attempt_idempotency_keys(
    database: Database,
    redis_client: Redis,
) -> None:
    observed: list[tuple[str, str]] = []

    async def capture(context: HandlerContext) -> None:
        observed.append((context.logical_operation_key, context.attempt_key))

    handlers = HandlerRegistry()
    handlers.register("capture", capture)
    definition_id = await create_definition(
        database,
        name="handler_keys",
        tasks=[TaskDefinitionCreate(task_key="effect", handler="capture")],
    )
    workflow_run_id = await create_run(
        database,
        definition_id=definition_id,
        tenant_id=uuid4(),
    )
    [task_run_id] = await Scheduler(database).schedule_ready_tasks()
    task_queue = RedisTaskQueue(
        redis_client,
        stream="test:key-tasks",
        group="key-workers",
    )
    await task_queue.ensure_group()
    await OutboxDispatcher(database, task_queue).dispatch_once()
    worker = DistributedWorker(
        database,
        task_queue,
        handlers,
        worker_id=uuid4(),
        hostname="key-worker",
        capacity=1,
        poll_block_ms=20,
    )
    await worker.start()

    await worker.run_once()

    assert observed == [
        (f"{workflow_run_id}:effect", f"{task_run_id}:1"),
    ]
