import asyncio
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

import pytest
from redis.asyncio import Redis
from sqlalchemy import func, select

from resilio.db.models import (
    AttemptStatus,
    ExecutionEvent,
    TaskAttempt,
    TaskRun,
    TaskStatus,
    WorkerStatus,
    WorkflowRun,
)
from resilio.db.session import Database
from resilio.dispatcher import OutboxDispatcher
from resilio.reaper import LeaseReaper
from resilio.retry_scheduler import RetryScheduler
from resilio.scheduler import Scheduler
from resilio.worker.contracts import WorkerRegistrationRequest
from resilio.worker.handlers import default_handler_registry
from resilio.worker.queue import RedisTaskQueue
from resilio.worker.registry import WorkerRegistry
from resilio.worker.runtime import DistributedWorker
from resilio.workflow.contracts import (
    TaskDefinitionCreate,
    WorkflowDefinitionCreate,
    WorkflowRunCreate,
)
from resilio.workflow.execution import StaleLeaseError, TaskExecutionService
from resilio.workflow.service import WorkflowService

pytestmark = pytest.mark.integration


@dataclass
class MutableClock:
    value: datetime

    def __call__(self) -> datetime:
        return self.value

    def advance(self, seconds: float) -> None:
        self.value += timedelta(seconds=seconds)


async def create_queued_task(
    database: Database,
    *,
    name: str,
    handler: str = "noop",
    configuration: dict[str, object] | None = None,
) -> tuple[UUID, UUID]:
    async with database.session() as session:
        definition = await WorkflowService(session).create_definition(
            WorkflowDefinitionCreate(
                name=name,
                tasks=[
                    TaskDefinitionCreate(
                        task_key="only",
                        handler=handler,
                        configuration=configuration or {},
                    )
                ],
            )
        )
    async with database.session() as session:
        run = await WorkflowService(session).start_run(
            WorkflowRunCreate(
                workflow_definition_id=definition.id,
                tenant_id=uuid4(),
                input={},
            )
        )
    [task_run_id] = await Scheduler(database).schedule_ready_tasks()
    return run.workflow_run_id, task_run_id


async def register_worker(
    database: Database,
    worker_id: UUID,
    clock: MutableClock,
) -> None:
    await WorkerRegistry(database, now=clock).register(
        WorkerRegistrationRequest(
            worker_id=worker_id,
            hostname=f"worker-{worker_id}",
            capacity=1,
        )
    )


async def test_lease_heartbeat_extends_ownership_past_original_expiry(
    database: Database,
) -> None:
    clock = MutableClock(datetime(2030, 1, 1, tzinfo=UTC))
    workflow_run_id, task_run_id = await create_queued_task(database, name="lease_heartbeat")
    worker_id = uuid4()
    await register_worker(database, worker_id, clock)
    execution = TaskExecutionService(database, lease_duration_seconds=10, now=clock)

    claim = await execution.claim_task(task_run_id, worker_id=worker_id)
    assert claim.lease_token is not None
    original_expiry = claim.lease_expires_at
    clock.advance(5)
    extended_expiry = await execution.heartbeat_task(
        task_run_id,
        worker_id=worker_id,
        lease_token=claim.lease_token,
    )
    assert original_expiry is not None
    assert extended_expiry == original_expiry + timedelta(seconds=5)

    clock.advance(5)
    assert (
        await LeaseReaper(
            database,
            worker_dead_after_seconds=1_000,
            now=clock,
        ).reap_once()
    ).recovered_tasks == 0
    await execution.complete_task(
        task_run_id,
        worker_id=worker_id,
        lease_token=claim.lease_token,
    )

    async with database.session() as session:
        workflow = await session.get(WorkflowRun, workflow_run_id)
        task = await session.get(TaskRun, task_run_id)
    assert workflow is not None
    assert workflow.status.value == "SUCCEEDED"
    assert task is not None
    assert task.attempt_count == 1
    assert task.lease_token is None
    assert task.lease_expires_at is None


async def test_expiry_boundary_recovers_and_fences_old_worker(database: Database) -> None:
    clock = MutableClock(datetime(2030, 1, 1, tzinfo=UTC))
    _, task_run_id = await create_queued_task(database, name="lease_boundary")
    first_worker_id = uuid4()
    second_worker_id = uuid4()
    await register_worker(database, first_worker_id, clock)
    await register_worker(database, second_worker_id, clock)
    execution = TaskExecutionService(database, lease_duration_seconds=10, now=clock)
    first_claim = await execution.claim_task(task_run_id, worker_id=first_worker_id)
    assert first_claim.lease_token is not None

    clock.advance(10)
    with pytest.raises(StaleLeaseError, match="expired"):
        await execution.complete_task(
            task_run_id,
            worker_id=first_worker_id,
            lease_token=first_claim.lease_token,
        )

    recovered = await LeaseReaper(
        database,
        worker_dead_after_seconds=1_000,
        now=clock,
    ).reap_once()
    assert recovered.recovered_tasks == 1
    async with database.session() as session:
        waiting_task = await session.get(TaskRun, task_run_id)
    assert waiting_task is not None
    assert waiting_task.next_retry_at is not None
    clock.value = waiting_task.next_retry_at
    assert await RetryScheduler(database, now=clock).activate_due_tasks() == [task_run_id]
    assert await Scheduler(database).schedule_ready_tasks() == [task_run_id]
    second_claim = await execution.claim_task(task_run_id, worker_id=second_worker_id)
    assert second_claim.lease_token is not None

    with pytest.raises(StaleLeaseError):
        await execution.complete_task(
            task_run_id,
            worker_id=first_worker_id,
            lease_token=first_claim.lease_token,
        )
    await execution.complete_task(
        task_run_id,
        worker_id=second_worker_id,
        lease_token=second_claim.lease_token,
    )

    async with database.session() as session:
        task = await session.get(TaskRun, task_run_id)
        expired_events = await session.scalar(
            select(func.count())
            .select_from(ExecutionEvent)
            .where(
                ExecutionEvent.task_run_id == task_run_id,
                ExecutionEvent.event_type == "TASK_LEASE_EXPIRED",
            )
        )
    assert task is not None
    assert task.status == TaskStatus.SUCCEEDED
    assert task.attempt_count == 2
    assert task.assigned_worker_id == second_worker_id
    assert expired_events == 1


async def test_concurrent_reapers_recover_expired_task_once(database: Database) -> None:
    clock = MutableClock(datetime(2030, 1, 1, tzinfo=UTC))
    _, task_run_id = await create_queued_task(database, name="reaper_race")
    worker_id = uuid4()
    await register_worker(database, worker_id, clock)
    execution = TaskExecutionService(database, lease_duration_seconds=5, now=clock)
    await execution.claim_task(task_run_id, worker_id=worker_id)
    clock.advance(5)

    first, second = await asyncio.gather(
        LeaseReaper(database, worker_dead_after_seconds=100, now=clock).reap_once(),
        LeaseReaper(database, worker_dead_after_seconds=100, now=clock).reap_once(),
    )

    assert first.recovered_tasks + second.recovered_tasks == 1
    async with database.session() as session:
        task = await session.get(TaskRun, task_run_id)
        expired_events = await session.scalar(
            select(func.count())
            .select_from(ExecutionEvent)
            .where(
                ExecutionEvent.task_run_id == task_run_id,
                ExecutionEvent.event_type == "TASK_LEASE_EXPIRED",
            )
        )
        attempt = await session.scalar(
            select(TaskAttempt).where(TaskAttempt.task_run_id == task_run_id)
        )
    assert task is not None
    assert task.status == TaskStatus.RETRY_WAIT
    assert attempt is not None
    assert attempt.status == AttemptStatus.ABANDONED
    assert attempt.retryable is True
    assert expired_events == 1


async def test_worker_heartbeat_distinguishes_live_and_dead_workers(database: Database) -> None:
    clock = MutableClock(datetime(2030, 1, 1, tzinfo=UTC))
    live_worker_id = uuid4()
    dead_worker_id = uuid4()
    registry = WorkerRegistry(database, now=clock)
    for worker_id in (live_worker_id, dead_worker_id):
        await registry.register(
            WorkerRegistrationRequest(
                worker_id=worker_id,
                hostname=f"worker-{worker_id}",
                capacity=1,
            )
        )

    clock.advance(5)
    await registry.heartbeat(live_worker_id)
    result = await LeaseReaper(
        database,
        worker_dead_after_seconds=3,
        now=clock,
    ).reap_once()

    assert result.dead_workers == 1
    live_worker = await registry.get(live_worker_id)
    dead_worker = await registry.get(dead_worker_id)
    assert live_worker is not None and live_worker.status == WorkerStatus.ONLINE
    assert dead_worker is not None and dead_worker.status == WorkerStatus.DEAD


async def test_runtime_heartbeats_long_handler_lease(
    database: Database,
    redis_client: Redis,
) -> None:
    workflow_run_id, _ = await create_queued_task(
        database,
        name="runtime_heartbeat",
        handler="sleep",
        configuration={"seconds": 0.8},
    )
    task_queue = RedisTaskQueue(redis_client, stream="test:tasks", group="test-workers")
    await task_queue.ensure_group()
    assert (await OutboxDispatcher(database, task_queue).dispatch_once()).published == 1
    worker = DistributedWorker(
        database,
        task_queue,
        default_handler_registry(),
        worker_id=uuid4(),
        hostname="heartbeat-worker",
        capacity=1,
        poll_block_ms=20,
        lease_duration_seconds=0.5,
        lease_heartbeat_seconds=0.1,
        worker_heartbeat_seconds=1,
        pending_idle_ms=1_000,
    )
    await worker.start()
    execution = asyncio.create_task(worker.run_once())
    recovered = 0
    while not execution.done():
        await asyncio.sleep(0.15)
        recovered += (
            await LeaseReaper(database, worker_dead_after_seconds=100).reap_once()
        ).recovered_tasks
    result = await execution

    assert recovered == 0
    assert result.executed == 1
    async with database.session() as session:
        workflow = await session.get(WorkflowRun, workflow_run_id)
    assert workflow is not None
    assert workflow.status.value == "SUCCEEDED"
