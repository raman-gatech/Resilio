import asyncio
from collections.abc import Sequence
from uuid import UUID, uuid4

import pytest
from redis.asyncio import Redis
from sqlalchemy import func, select

from resilio.db.models import OutboxEvent, TaskRun, WorkflowRun, WorkflowStatus
from resilio.db.session import Database
from resilio.dispatcher import OutboxDispatcher
from resilio.scheduler import Scheduler
from resilio.worker.handlers import HandlerContext, HandlerRegistry
from resilio.worker.queue import RedisTaskQueue
from resilio.worker.runtime import DistributedWorker
from resilio.workflow.contracts import (
    TaskDefinitionCreate,
    WorkflowDefinitionCreate,
    WorkflowRunCreate,
)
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
                input={},
            )
        )
    return run.workflow_run_id


def queue(redis_client: Redis) -> RedisTaskQueue:
    return RedisTaskQueue(redis_client, stream="test:tasks", group="test-workers")


async def test_dispatcher_restart_reconciles_committed_outbox(
    database: Database,
    redis_client: Redis,
) -> None:
    await create_run(
        database,
        [TaskDefinitionCreate(task_key="only", handler="noop")],
        name="dispatcher_restart",
    )
    task_queue = queue(redis_client)
    await task_queue.ensure_group()

    await Scheduler(database).schedule_ready_tasks()
    assert await redis_client.xlen(task_queue.stream) == 0
    async with database.session() as session:
        outbox_event = await session.scalar(select(OutboxEvent))
    assert outbox_event is not None
    assert outbox_event.published_at is None

    first_process = OutboxDispatcher(database, task_queue)
    assert (await first_process.dispatch_once()).published == 1
    restarted_process = OutboxDispatcher(database, task_queue)
    replay = await restarted_process.dispatch_once()

    assert replay.selected == 0
    assert await redis_client.xlen(task_queue.stream) == 1
    async with database.session() as session:
        outbox_event = await session.scalar(select(OutboxEvent))
    assert outbox_event is not None
    assert outbox_event.published_at is not None
    assert outbox_event.publication_attempts == 1
    assert outbox_event.transport_message_id is not None


async def test_redis_outage_preserves_outbox_for_later_replay(
    database: Database,
    redis_client: Redis,
) -> None:
    await create_run(
        database,
        [TaskDefinitionCreate(task_key="only", handler="noop")],
        name="redis_outage",
    )
    await Scheduler(database).schedule_ready_tasks()
    unavailable_redis = Redis.from_url(
        "redis://127.0.0.1:1/0",
        decode_responses=True,
        socket_connect_timeout=0.1,
        socket_timeout=0.1,
    )
    try:
        unavailable_queue = RedisTaskQueue(
            unavailable_redis,
            stream="unavailable:tasks",
            group="unavailable-workers",
        )
        failed = await OutboxDispatcher(database, unavailable_queue).dispatch_once()
    finally:
        await unavailable_redis.aclose()

    assert failed.selected == 1
    assert failed.failed == 1
    assert failed.published == 0
    async with database.session() as session:
        outbox_event = await session.scalar(select(OutboxEvent))
    assert outbox_event is not None
    assert outbox_event.published_at is None
    assert outbox_event.publication_attempts == 1
    assert outbox_event.last_error is not None

    task_queue = queue(redis_client)
    await task_queue.ensure_group()
    recovered = await OutboxDispatcher(database, task_queue).dispatch_once()

    assert recovered.published == 1
    assert await redis_client.xlen(task_queue.stream) == 1
    async with database.session() as session:
        outbox_event = await session.scalar(select(OutboxEvent))
    assert outbox_event is not None
    assert outbox_event.published_at is not None
    assert outbox_event.publication_attempts == 2
    assert outbox_event.last_error is None


class SimulatedProcessCrash(BaseException):
    """Interrupt a transaction without letting the dispatcher handle the error."""


class CrashAfterRedisPublish:
    """Publish successfully, then simulate process death before the DB commit."""

    def __init__(self, task_queue: RedisTaskQueue) -> None:
        self._task_queue = task_queue

    async def publish(
        self,
        task_run_id: UUID,
        *,
        delivery_id: UUID | None = None,
        trace_context: dict[str, str] | None = None,
    ) -> str:
        await self._task_queue.publish(
            task_run_id,
            delivery_id=delivery_id,
            trace_context=trace_context,
        )
        raise SimulatedProcessCrash


async def test_crash_after_publish_replays_and_executes_handler_once(
    database: Database,
    redis_client: Redis,
) -> None:
    calls = 0
    call_lock = asyncio.Lock()

    async def counted_handler(_: HandlerContext) -> dict[str, bool]:
        nonlocal calls
        async with call_lock:
            calls += 1
        await asyncio.sleep(0.02)
        return {"ok": True}

    workflow_run_id = await create_run(
        database,
        [TaskDefinitionCreate(task_key="only", handler="counted")],
        name="crash_after_publish",
    )
    task_queue = queue(redis_client)
    await task_queue.ensure_group()
    await Scheduler(database).schedule_ready_tasks()

    with pytest.raises(SimulatedProcessCrash):
        await OutboxDispatcher(
            database,
            CrashAfterRedisPublish(task_queue),
        ).dispatch_once()

    assert await redis_client.xlen(task_queue.stream) == 1
    async with database.session() as session:
        outbox_event = await session.scalar(select(OutboxEvent))
    assert outbox_event is not None
    assert outbox_event.published_at is None
    assert outbox_event.publication_attempts == 0

    assert (await OutboxDispatcher(database, task_queue).dispatch_once()).published == 1
    assert await redis_client.xlen(task_queue.stream) == 2

    handlers = HandlerRegistry()
    handlers.register("counted", counted_handler)
    workers = [
        DistributedWorker(
            database,
            task_queue,
            handlers,
            worker_id=uuid4(),
            hostname=f"duplicate-worker-{index}",
            capacity=1,
            poll_block_ms=20,
        )
        for index in range(2)
    ]
    await asyncio.gather(*(worker.start() for worker in workers))
    results = await asyncio.gather(*(worker.run_once() for worker in workers))

    assert calls == 1
    assert sum(result.executed for result in results) == 1
    assert sum(result.duplicates for result in results) == 1
    assert await task_queue.pending_count() == 0
    async with database.session() as session:
        workflow = await session.get(WorkflowRun, workflow_run_id)
    assert workflow is not None
    assert workflow.status == WorkflowStatus.SUCCEEDED


async def test_concurrent_dispatchers_publish_each_outbox_row_once(
    database: Database,
    redis_client: Redis,
) -> None:
    task_count = 20
    await create_run(
        database,
        [
            TaskDefinitionCreate(task_key=f"root_{index}", handler="noop")
            for index in range(task_count)
        ],
        name="concurrent_dispatchers",
    )
    task_queue = queue(redis_client)
    await task_queue.ensure_group()
    await Scheduler(database).schedule_ready_tasks()

    first, second = await asyncio.gather(
        OutboxDispatcher(database, task_queue, batch_size=10).dispatch_once(),
        OutboxDispatcher(database, task_queue, batch_size=10).dispatch_once(),
    )

    assert first.published + second.published == task_count
    assert await redis_client.xlen(task_queue.stream) == task_count
    async with database.session() as session:
        published = await session.scalar(
            select(func.count())
            .select_from(OutboxEvent)
            .where(OutboxEvent.published_at.is_not(None))
        )
        attempts = list((await session.scalars(select(OutboxEvent.publication_attempts))).all())
        queued_tasks = await session.scalar(select(func.count()).select_from(TaskRun))
    assert published == task_count
    assert attempts == [1] * task_count
    assert queued_tasks == task_count
