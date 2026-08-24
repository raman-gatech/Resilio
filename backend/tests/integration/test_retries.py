import asyncio
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from uuid import UUID, uuid4

import pytest
from asgi_lifespan import LifespanManager
from httpx import ASGITransport, AsyncClient
from redis.asyncio import Redis
from sqlalchemy import select

from resilio.db.models import AttemptStatus, TaskAttempt, TaskRun, TaskStatus, WorkflowRun
from resilio.db.session import Database
from resilio.dispatcher import OutboxDispatcher
from resilio.main import create_app
from resilio.readiness import ReadinessResult
from resilio.retry_scheduler import RetryScheduler
from resilio.scheduler import Scheduler
from resilio.worker.handlers import (
    HandlerContext,
    HandlerRegistry,
    PermanentTaskError,
    RetryableTaskError,
)
from resilio.worker.queue import RedisTaskQueue
from resilio.worker.runtime import DistributedWorker
from resilio.workflow.contracts import (
    TaskDefinitionCreate,
    WorkflowDefinitionCreate,
    WorkflowRunCreate,
)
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


async def create_run(
    database: Database,
    *,
    name: str,
    task: TaskDefinitionCreate,
) -> tuple[UUID, UUID]:
    async with database.session() as session:
        definition = await WorkflowService(session).create_definition(
            WorkflowDefinitionCreate(name=name, tasks=[task])
        )
    async with database.session() as session:
        run = await WorkflowService(session).start_run(
            WorkflowRunCreate(
                workflow_definition_id=definition.id,
                tenant_id=uuid4(),
                input={"test": name},
            )
        )
    [task_run_id] = await Scheduler(database).schedule_ready_tasks()
    return run.workflow_run_id, task_run_id


def make_queue(redis_client: Redis) -> RedisTaskQueue:
    return RedisTaskQueue(redis_client, stream="test:retry-tasks", group="retry-workers")


def make_worker(
    database: Database,
    task_queue: RedisTaskQueue,
    handlers: HandlerRegistry,
) -> DistributedWorker:
    return DistributedWorker(
        database,
        task_queue,
        handlers,
        worker_id=uuid4(),
        hostname="retry-worker",
        capacity=1,
        poll_block_ms=20,
    )


async def dispatch(task_queue: RedisTaskQueue, database: Database) -> None:
    await task_queue.ensure_group()
    assert (await OutboxDispatcher(database, task_queue).dispatch_once()).published == 1


async def task_snapshot(database: Database, task_run_id: UUID) -> TaskRun:
    async with database.session() as session:
        task = await session.get(TaskRun, task_run_id)
        assert task is not None
        session.expunge(task)
        return task


async def attempt_statuses(
    database: Database,
    task_run_id: UUID,
) -> Sequence[AttemptStatus]:
    async with database.session() as session:
        attempts = (
            await session.scalars(
                select(TaskAttempt)
                .where(TaskAttempt.task_run_id == task_run_id)
                .order_by(TaskAttempt.attempt_number)
            )
        ).all()
        return [attempt.status for attempt in attempts]


async def activate_at_due_time(database: Database, task: TaskRun) -> tuple[list[UUID], list[UUID]]:
    assert task.next_retry_at is not None
    clock = lambda: task.next_retry_at  # noqa: E731
    return await asyncio.gather(
        RetryScheduler(database, now=clock).activate_due_tasks(),
        RetryScheduler(database, now=clock).activate_due_tasks(),
    )


async def test_retriable_failure_recovers_after_due_backoff_once(
    database: Database,
    redis_client: Redis,
) -> None:
    calls = 0

    async def transient(_: HandlerContext) -> dict[str, bool]:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise RetryableTaskError("temporary dependency outage")
        return {"recovered": True}

    handlers = HandlerRegistry()
    handlers.register("transient", transient)
    workflow_run_id, task_run_id = await create_run(
        database,
        name="retry_success",
        task=TaskDefinitionCreate(
            task_key="only",
            handler="transient",
            max_attempts=2,
            retry_base_seconds=1,
            retry_max_seconds=1,
            retry_jitter_ratio=0,
        ),
    )
    task_queue = make_queue(redis_client)
    await dispatch(task_queue, database)
    worker = make_worker(database, task_queue, handlers)
    await worker.start()

    first = await worker.run_once()
    waiting = await task_snapshot(database, task_run_id)

    assert first.failed == 1
    assert waiting.status == TaskStatus.RETRY_WAIT
    assert waiting.next_retry_at is not None
    activations = await activate_at_due_time(database, waiting)
    assert sum(len(batch) for batch in activations) == 1
    assert await Scheduler(database).schedule_ready_tasks() == [task_run_id]
    await dispatch(task_queue, database)

    second = await worker.run_once()

    assert second.executed == 1
    assert second.failed == 0
    assert calls == 2
    assert await attempt_statuses(database, task_run_id) == [
        AttemptStatus.FAILED,
        AttemptStatus.SUCCEEDED,
    ]
    async with database.session() as session:
        workflow = await session.get(WorkflowRun, workflow_run_id)
    assert workflow is not None
    assert workflow.status.value == "SUCCEEDED"


async def test_permanent_failure_does_not_consume_retry_budget(
    database: Database,
    redis_client: Redis,
) -> None:
    async def invalid(_: HandlerContext) -> None:
        raise PermanentTaskError("invalid customer identifier")

    handlers = HandlerRegistry()
    handlers.register("invalid", invalid)
    workflow_run_id, task_run_id = await create_run(
        database,
        name="permanent_failure",
        task=TaskDefinitionCreate(task_key="only", handler="invalid", max_attempts=5),
    )
    task_queue = make_queue(redis_client)
    await dispatch(task_queue, database)
    worker = make_worker(database, task_queue, handlers)
    await worker.start()

    result = await worker.run_once()
    task = await task_snapshot(database, task_run_id)

    assert result.failed == 1
    assert task.status == TaskStatus.FAILED
    assert task.attempt_count == 1
    assert await attempt_statuses(database, task_run_id) == [AttemptStatus.FAILED]
    async with database.session() as session:
        workflow = await session.get(WorkflowRun, workflow_run_id)
    assert workflow is not None and workflow.status.value == "FAILED"


async def test_handler_timeout_is_persisted_as_retriable_attempt(
    database: Database,
    redis_client: Redis,
) -> None:
    late_handler_finished = asyncio.Event()

    async def ignores_cancellation(_: HandlerContext) -> dict[str, bool]:
        try:
            await asyncio.sleep(2)
        except asyncio.CancelledError:
            await asyncio.sleep(0.1)
            late_handler_finished.set()
            return {"late": True}
        return {"late": False}

    handlers = HandlerRegistry()
    handlers.register("ignores-cancellation", ignores_cancellation)
    _, task_run_id = await create_run(
        database,
        name="handler_timeout",
        task=TaskDefinitionCreate(
            task_key="only",
            handler="ignores-cancellation",
            timeout_seconds=1,
            max_attempts=2,
            retry_base_seconds=1,
            retry_max_seconds=1,
            retry_jitter_ratio=0,
        ),
    )
    task_queue = make_queue(redis_client)
    await dispatch(task_queue, database)
    worker = make_worker(database, task_queue, handlers)
    await worker.start()

    result = await worker.run_once()
    task = await task_snapshot(database, task_run_id)

    assert result.failed == 1
    assert task.status == TaskStatus.RETRY_WAIT
    assert task.error is not None and task.error["type"] == "TimeoutError"
    assert await attempt_statuses(database, task_run_id) == [AttemptStatus.TIMED_OUT]
    await asyncio.wait_for(late_handler_finished.wait(), timeout=1)
    assert (await task_snapshot(database, task_run_id)).status == TaskStatus.RETRY_WAIT


async def test_retry_exhaustion_enters_dead_letter_and_is_queryable(
    database: Database,
    redis_client: Redis,
) -> None:
    async def unavailable(_: HandlerContext) -> None:
        raise RetryableTaskError("service unavailable")

    handlers = HandlerRegistry()
    handlers.register("unavailable", unavailable)
    source_workflow_run_id, task_run_id = await create_run(
        database,
        name="retry_exhaustion",
        task=TaskDefinitionCreate(
            task_key="only",
            handler="unavailable",
            max_attempts=2,
            retry_base_seconds=1,
            retry_max_seconds=1,
            retry_jitter_ratio=0,
        ),
    )
    task_queue = make_queue(redis_client)
    await dispatch(task_queue, database)
    worker = make_worker(database, task_queue, handlers)
    await worker.start()

    assert (await worker.run_once()).failed == 1
    waiting = await task_snapshot(database, task_run_id)
    [activated, duplicate] = await activate_at_due_time(database, waiting)
    assert len(activated) + len(duplicate) == 1
    await Scheduler(database).schedule_ready_tasks()
    await dispatch(task_queue, database)
    assert (await worker.run_once()).failed == 1

    task = await task_snapshot(database, task_run_id)
    assert task.status == TaskStatus.DEAD_LETTER
    assert task.attempt_count == 2
    assert await attempt_statuses(database, task_run_id) == [
        AttemptStatus.FAILED,
        AttemptStatus.FAILED,
    ]

    application = create_app(database=database, readiness=ReadyDependencies())
    async with LifespanManager(application):
        async with AsyncClient(
            transport=ASGITransport(app=application),
            base_url="http://test",
        ) as client:
            attempts = await client.get(f"/v1/task-runs/{task_run_id}/attempts")
            dead_letters = await client.get("/v1/dead-letter-tasks")
            replay = await client.post(f"/v1/dead-letter-tasks/{task_run_id}/retry")
            replay_tasks = await client.get(
                f"/v1/workflow-runs/{replay.json()['workflow_run_id']}/tasks"
            )
            invalid_replay = await client.post(
                f"/v1/dead-letter-tasks/{replay_tasks.json()[0]['task_run_id']}/retry"
            )
            source_events = await client.get(f"/v1/workflow-runs/{source_workflow_run_id}/events")
            replay_events = await client.get(
                f"/v1/workflow-runs/{replay.json()['workflow_run_id']}/events"
            )

    assert attempts.status_code == 200
    assert [attempt["attempt_number"] for attempt in attempts.json()] == [1, 2]
    assert dead_letters.status_code == 200
    assert [row["task_run_id"] for row in dead_letters.json()] == [str(task_run_id)]
    assert replay.status_code == 201
    assert replay.json()["workflow_run_id"] != str(source_workflow_run_id)
    assert replay.json()["input"] == {"test": "retry_exhaustion"}
    assert invalid_replay.status_code == 409
    assert invalid_replay.json()["detail"]["code"] == "task_not_dead_lettered"
    assert source_events.json()[-1]["event_type"] == "DEAD_LETTER_REPLAY_STARTED"
    assert replay_events.json()[0]["metadata"]["replay_of_task_run_id"] == str(task_run_id)


async def test_retry_scheduler_ignores_future_retry(database: Database) -> None:
    future = datetime(2100, 1, 1, tzinfo=UTC)
    _, task_run_id = await create_run(
        database,
        name="future_retry",
        task=TaskDefinitionCreate(task_key="only", handler="noop"),
    )
    async with database.session() as session:
        async with session.begin():
            task = await session.get(TaskRun, task_run_id, with_for_update=True)
            assert task is not None
            task.status = TaskStatus.RETRY_WAIT
            task.next_retry_at = future

    activated = await RetryScheduler(
        database,
        now=lambda: datetime(2099, 1, 1, tzinfo=UTC),
    ).activate_due_tasks()

    assert activated == []
    assert (await task_snapshot(database, task_run_id)).status == TaskStatus.RETRY_WAIT
