import asyncio
from collections.abc import Sequence
from uuid import UUID, uuid4

import pytest
from redis.asyncio import Redis
from sqlalchemy import select

from resilio.db.models import TaskRun, TaskStatus, Worker, WorkflowRun, WorkflowStatus
from resilio.db.session import Database
from resilio.dispatcher import OutboxDispatcher
from resilio.scheduler import Scheduler
from resilio.worker.contracts import ClaimedTask, WorkerRegistrationRequest
from resilio.worker.handlers import HandlerContext, HandlerRegistry, default_handler_registry
from resilio.worker.queue import RedisTaskQueue
from resilio.worker.registry import WorkerRegistry
from resilio.worker.runtime import DistributedWorker
from resilio.workflow.contracts import (
    TaskDefinitionCreate,
    WorkflowDefinitionCreate,
    WorkflowRunCreate,
)
from resilio.workflow.execution import TaskExecutionService, WorkerCapacityError
from resilio.workflow.service import WorkflowService

pytestmark = pytest.mark.integration


async def create_run(
    database: Database,
    tasks: Sequence[TaskDefinitionCreate],
    *,
    name: str,
) -> UUID:
    async with database.session() as session:
        definition = await WorkflowService(session).create_definition(
            WorkflowDefinitionCreate(name=name, tasks=list(tasks))
        )
    async with database.session() as session:
        run = await WorkflowService(session).start_run(
            WorkflowRunCreate(
                workflow_definition_id=definition.id,
                tenant_id=uuid4(),
                input={"source": name},
            )
        )
    return run.workflow_run_id


def queue(redis_client: Redis) -> RedisTaskQueue:
    return RedisTaskQueue(redis_client, stream="test:tasks", group="test-workers")


def worker(
    database: Database,
    task_queue: RedisTaskQueue,
    *,
    worker_id: UUID,
    capacity: int,
    handlers: HandlerRegistry | None = None,
) -> DistributedWorker:
    return DistributedWorker(
        database,
        task_queue,
        handlers or default_handler_registry(),
        worker_id=worker_id,
        hostname=f"worker-{worker_id}",
        capacity=capacity,
        poll_block_ms=20,
    )


async def test_redis_consumer_group_delivery_and_ack(redis_client: Redis) -> None:
    task_queue = queue(redis_client)
    await task_queue.ensure_group()
    task_run_id = uuid4()
    delivery_id = uuid4()

    message_id = await task_queue.publish(task_run_id, delivery_id=delivery_id)
    messages = await task_queue.read(consumer="one", count=1, block_ms=20)

    assert [(message.message_id, message.task_run_id) for message in messages] == [
        (message_id, task_run_id)
    ]
    assert messages[0].delivery_id == delivery_id
    assert await task_queue.pending_count() == 1
    assert await task_queue.acknowledge(message_id) == 1
    assert await task_queue.pending_count() == 0


async def test_stale_pending_delivery_moves_to_live_consumer(redis_client: Redis) -> None:
    task_queue = queue(redis_client)
    await task_queue.ensure_group()
    task_run_id = uuid4()
    await task_queue.publish(task_run_id)
    [original] = await task_queue.read(consumer="dead-worker", count=1, block_ms=20)
    await asyncio.sleep(0.02)

    [claimed] = await task_queue.claim_stale(
        consumer="live-worker",
        count=1,
        min_idle_ms=10,
    )

    assert claimed.message_id == original.message_id
    assert claimed.task_run_id == task_run_id
    assert await task_queue.acknowledge(claimed.message_id) == 1


async def test_two_workers_execute_wide_workflow(
    database: Database,
    redis_client: Redis,
) -> None:
    task_count = 8
    workflow_run_id = await create_run(
        database,
        [
            TaskDefinitionCreate(task_key=f"task_{index}", handler="noop")
            for index in range(task_count)
        ],
        name="multi_worker",
    )
    task_queue = queue(redis_client)
    await task_queue.ensure_group()
    workers = [
        worker(database, task_queue, worker_id=uuid4(), capacity=2),
        worker(database, task_queue, worker_id=uuid4(), capacity=2),
    ]
    await asyncio.gather(*(current.start() for current in workers))

    scheduled = await Scheduler(database).schedule_ready_tasks()
    dispatched = await OutboxDispatcher(database, task_queue).dispatch_once()
    assert len(scheduled) == task_count
    assert dispatched.published == task_count
    for _ in range(2):
        results = await asyncio.gather(*(current.run_once() for current in workers))
        assert sum(result.executed for result in results) == 4

    async with database.session() as session:
        workflow = await session.get(WorkflowRun, workflow_run_id)
        task_rows = list(
            (
                await session.scalars(
                    select(TaskRun).where(TaskRun.workflow_run_id == workflow_run_id)
                )
            ).all()
        )
        worker_rows = list((await session.scalars(select(Worker))).all())
    assert workflow is not None
    assert workflow.status == WorkflowStatus.SUCCEEDED
    assert {task.status for task in task_rows} == {TaskStatus.SUCCEEDED}
    assert {task.assigned_worker_id for task in task_rows} == {
        current.worker_id for current in workers
    }
    assert sum(current.completed_tasks for current in worker_rows) == task_count
    assert all(current.active_tasks == 0 for current in worker_rows)
    assert await task_queue.pending_count() == 0


async def test_duplicate_deliveries_execute_handler_once(
    database: Database,
    redis_client: Redis,
) -> None:
    calls = 0
    calls_lock = asyncio.Lock()

    async def counted_handler(_: HandlerContext) -> dict[str, bool]:
        nonlocal calls
        async with calls_lock:
            calls += 1
        await asyncio.sleep(0.02)
        return {"counted": True}

    handlers = HandlerRegistry()
    handlers.register("counted", counted_handler)
    workflow_run_id = await create_run(
        database,
        [TaskDefinitionCreate(task_key="only", handler="counted")],
        name="duplicate_delivery",
    )
    task_queue = queue(redis_client)
    await task_queue.ensure_group()
    first = worker(
        database,
        task_queue,
        worker_id=uuid4(),
        capacity=1,
        handlers=handlers,
    )
    second = worker(
        database,
        task_queue,
        worker_id=uuid4(),
        capacity=1,
        handlers=handlers,
    )
    await asyncio.gather(first.start(), second.start())
    [task_run_id] = await Scheduler(database).schedule_ready_tasks()
    assert (await OutboxDispatcher(database, task_queue).dispatch_once()).published == 1
    await task_queue.publish(task_run_id)

    results = await asyncio.gather(first.run_once(), second.run_once())

    assert calls == 1
    assert sum(result.executed for result in results) == 1
    assert sum(result.duplicates for result in results) == 1
    assert await task_queue.pending_count() == 0
    async with database.session() as session:
        workflow = await session.get(WorkflowRun, workflow_run_id)
    assert workflow is not None
    assert workflow.status == WorkflowStatus.SUCCEEDED


async def test_unknown_handler_persists_failure_and_acknowledges(
    database: Database,
    redis_client: Redis,
) -> None:
    workflow_run_id = await create_run(
        database,
        [TaskDefinitionCreate(task_key="only", handler="not-installed")],
        name="unknown_handler",
    )
    task_queue = queue(redis_client)
    current = worker(database, task_queue, worker_id=uuid4(), capacity=1)
    await current.start()
    await Scheduler(database).schedule_ready_tasks()
    assert (await OutboxDispatcher(database, task_queue).dispatch_once()).published == 1

    result = await current.run_once()

    assert result.executed == 1
    assert result.failed == 1
    assert await task_queue.pending_count() == 0
    async with database.session() as session:
        workflow = await session.get(WorkflowRun, workflow_run_id)
        task = await session.scalar(
            select(TaskRun).where(TaskRun.workflow_run_id == workflow_run_id)
        )
        worker_row = await session.get(Worker, current.worker_id)
    assert workflow is not None
    assert workflow.status == WorkflowStatus.FAILED
    assert task is not None
    assert task.status == TaskStatus.FAILED
    assert task.error == {
        "type": "UnknownHandlerError",
        "message": "Handler 'not-installed' is not registered",
    }
    assert worker_row is not None
    assert worker_row.active_tasks == 0
    assert worker_row.failed_tasks == 1


async def test_worker_capacity_is_enforced_by_database(database: Database) -> None:
    workflow_run_id = await create_run(
        database,
        [
            TaskDefinitionCreate(task_key="left", handler="noop"),
            TaskDefinitionCreate(task_key="right", handler="noop"),
        ],
        name="capacity",
    )
    scheduled = await Scheduler(database).schedule_ready_tasks()
    assert len(scheduled) == 2
    worker_id = uuid4()
    await WorkerRegistry(database).register(
        WorkerRegistrationRequest(
            worker_id=worker_id,
            hostname="capacity-worker",
            capacity=1,
        )
    )
    execution = TaskExecutionService(database)

    outcomes = await asyncio.gather(
        *(execution.claim_task(task_run_id, worker_id=worker_id) for task_run_id in scheduled),
        return_exceptions=True,
    )

    claims = [outcome for outcome in outcomes if isinstance(outcome, ClaimedTask)]
    errors = [outcome for outcome in outcomes if isinstance(outcome, WorkerCapacityError)]
    assert len(claims) == 1
    assert len(errors) == 1
    await execution.complete_task(
        claims[0].task_run_id,
        worker_id=worker_id,
        lease_token=claims[0].lease_token,
    )
    remaining_task_id = next(
        task_run_id for task_run_id in scheduled if task_run_id != claims[0].task_run_id
    )
    second_claim = await execution.claim_task(remaining_task_id, worker_id=worker_id)
    await execution.complete_task(
        second_claim.task_run_id,
        worker_id=worker_id,
        lease_token=second_claim.lease_token,
    )

    snapshot = await WorkerRegistry(database).get(worker_id)
    assert snapshot is not None
    assert snapshot.active_tasks == 0
    assert snapshot.completed_tasks == 2
    async with database.session() as session:
        workflow = await session.get(WorkflowRun, workflow_run_id)
    assert workflow is not None
    assert workflow.status == WorkflowStatus.SUCCEEDED
