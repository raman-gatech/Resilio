"""Failure isolation across ordinary fan-out, compensation, and lease recovery."""

import asyncio
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

import pytest
from sqlalchemy import select, text

from alembic import command
from resilio.db.models import (
    ExecutionEvent,
    TaskRun,
    TaskStatus,
    Worker,
    WorkflowRun,
    WorkflowStatus,
)
from resilio.db.session import Database
from resilio.reaper import LeaseReaper
from resilio.retry_scheduler import RetryScheduler
from resilio.scheduler import Scheduler
from resilio.worker.contracts import ClaimedTask, WorkerRegistrationRequest
from resilio.worker.registry import WorkerRegistry
from resilio.workflow.contracts import (
    TaskDefinitionCreate,
    WorkflowDefinitionCreate,
    WorkflowRunCreate,
)
from resilio.workflow.execution import StaleLeaseError, TaskExecutionService
from resilio.workflow.service import WorkflowService
from resilio.workflow.state_machine import InvalidStateTransitionError
from tests.integration.conftest import integration_database_url, migration_config

pytestmark = pytest.mark.integration


@dataclass
class Clock:
    value: datetime

    def __call__(self) -> datetime:
        return self.value


async def start(database: Database, tasks: list[TaskDefinitionCreate]) -> UUID:
    async with database.session() as session:
        definition = await WorkflowService(session).create_definition(
            WorkflowDefinitionCreate(name="failure_isolation", tasks=tasks)
        )
    async with database.session() as session:
        run = await WorkflowService(session).start_run(
            WorkflowRunCreate(workflow_definition_id=definition.id, tenant_id=uuid4(), input={})
        )
    return run.workflow_run_id


async def snapshot(
    database: Database, run_id: UUID
) -> tuple[WorkflowRun, dict[str, TaskRun], list[ExecutionEvent]]:
    async with database.session() as session:
        run = await session.get(WorkflowRun, run_id)
        assert run is not None
        tasks = list(
            (await session.scalars(select(TaskRun).where(TaskRun.workflow_run_id == run_id))).all()
        )
        events = list(
            (
                await session.scalars(
                    select(ExecutionEvent)
                    .where(ExecutionEvent.workflow_run_id == run_id)
                    .order_by(ExecutionEvent.sequence)
                )
            ).all()
        )
    return run, {task.task_key: task for task in tasks}, events


async def mixed(
    database: Database, *, compensation: bool, child_stage: str
) -> tuple[UUID, TaskExecutionService, dict[str, TaskRun], Clock, UUID | None, ClaimedTask | None]:
    run_id = await start(
        database,
        [
            TaskDefinitionCreate(
                task_key="splitter",
                handler="fanout",
                compensation_handler="echo" if compensation else None,
            ),
            TaskDefinitionCreate(task_key="failer", handler="noop", max_attempts=1),
        ],
    )
    clock = Clock(datetime(2030, 1, 1, tzinfo=UTC))
    execution = TaskExecutionService(database, now=clock, lease_duration_seconds=10)
    scheduler = Scheduler(database)
    roots = await scheduler.schedule_ready_tasks()
    assert len(roots) == 2
    for task_id in roots:
        await execution.claim_task(task_id)
    _, tasks, _ = await snapshot(database, run_id)
    await execution.complete_task(
        tasks["splitter"].id,
        output={"dynamic_tasks": [{"id": "child", "handler": "noop"}]},
    )
    _, tasks, _ = await snapshot(database, run_id)
    worker_id = None
    claim = None
    if child_stage in {"QUEUED", "RUNNING"}:
        assert await scheduler.schedule_ready_tasks() == [tasks["splitter__fanout__child"].id]
    if child_stage == "RUNNING":
        worker_id = uuid4()
        await WorkerRegistry(database, now=clock).register(
            WorkerRegistrationRequest(worker_id=worker_id, hostname="audit-worker", capacity=1)
        )
        claim = await execution.claim_task(tasks["splitter__fanout__child"].id, worker_id=worker_id)
    return run_id, execution, tasks, clock, worker_id, claim


@pytest.mark.parametrize("child_stage", ["READY", "QUEUED", "RUNNING"])
@pytest.mark.parametrize("compensation", [False, True])
async def test_terminal_failure_stops_normal_fanout(
    database: Database, child_stage: str, compensation: bool
) -> None:
    run_id, execution, tasks, _, worker_id, claim = await mixed(
        database, compensation=compensation, child_stage=child_stage
    )
    await execution.fail_task(
        tasks["failer"].id, error_type="PermanentError", error_message="terminal"
    )
    run, tasks, events = await snapshot(database, run_id)
    child = tasks["splitter__fanout__child"]
    assert run.status == WorkflowStatus.FAILED
    assert child.status == (
        TaskStatus.CANCEL_REQUESTED if child_stage == "RUNNING" else TaskStatus.CANCELLED
    )
    assert run.remaining_tasks == int(compensation)
    expected = [e.task_run_id for e in events if e.event_type == "SAGA_COMPENSATION_READY"]
    assert set(await Scheduler(database).schedule_ready_tasks()) == set(expected)
    if child_stage == "QUEUED":
        with pytest.raises(InvalidStateTransitionError):
            await execution.claim_task(child.id)
    if claim is not None:
        await execution.complete_task(child.id, worker_id=worker_id, lease_token=claim.lease_token)
        _, tasks, _ = await snapshot(database, run_id)
        assert tasks[child.task_key].status == TaskStatus.CANCELLED
        async with database.session() as session:
            worker = await session.get(Worker, worker_id)
            assert worker is not None and worker.active_tasks == 0


@pytest.mark.parametrize("compensation_first", [False, True])
async def test_late_normal_completion_cannot_finish_or_corrupt_compensation(
    database: Database, compensation_first: bool
) -> None:
    run_id, execution, tasks, _, worker_id, claim = await mixed(
        database, compensation=True, child_stage="RUNNING"
    )
    assert claim is not None
    await execution.fail_task(
        tasks["failer"].id, error_type="PermanentError", error_message="terminal"
    )
    _, _, events = await snapshot(database, run_id)
    [compensation_id] = [
        event.task_run_id for event in events if event.event_type == "SAGA_COMPENSATION_READY"
    ]
    assert compensation_id is not None
    assert await Scheduler(database).schedule_ready_tasks() == [compensation_id]
    await execution.claim_task(compensation_id)
    child_id = tasks["splitter__fanout__child"].id
    first = compensation_id if compensation_first else child_id
    second = child_id if compensation_first else compensation_id
    for index, task_id in enumerate([first, second]):
        await execution.complete_task(
            task_id,
            worker_id=worker_id if task_id == child_id else None,
            lease_token=claim.lease_token if task_id == child_id else None,
        )
        run, current, events = await snapshot(database, run_id)
        assert run.status == WorkflowStatus.FAILED and run.remaining_tasks >= 0
        completed = [event for event in events if event.event_type == "SAGA_COMPENSATION_COMPLETED"]
        assert len(completed) == index
    assert run.remaining_tasks == 0
    assert current["splitter__fanout__child"].status == TaskStatus.CANCELLED
    with pytest.raises(StaleLeaseError):
        await execution.complete_task(child_id, worker_id=worker_id, lease_token=claim.lease_token)


async def test_final_lease_expiry_already_triggers_compensation(database: Database) -> None:
    run_id = await start(
        database,
        [
            TaskDefinitionCreate(task_key="reserve", handler="noop", compensation_handler="echo"),
            TaskDefinitionCreate(
                task_key="failer", handler="noop", depends_on=["reserve"], max_attempts=1
            ),
        ],
    )
    clock = Clock(datetime(2030, 1, 1, tzinfo=UTC))
    execution = TaskExecutionService(database, lease_duration_seconds=10, now=clock)
    [reserve_id] = await Scheduler(database).schedule_ready_tasks()
    await execution.claim_task(reserve_id)
    await execution.complete_task(reserve_id)
    [failer_id] = await Scheduler(database).schedule_ready_tasks()
    worker_id = uuid4()
    await WorkerRegistry(database, now=clock).register(
        WorkerRegistrationRequest(worker_id=worker_id, hostname="expiry-worker", capacity=1)
    )
    await execution.claim_task(failer_id, worker_id=worker_id)
    clock.value += timedelta(seconds=10)
    recovered = await LeaseReaper(database, worker_dead_after_seconds=1000, now=clock).reap_once()
    assert recovered.recovered_tasks == 1
    run, tasks, events = await snapshot(database, run_id)
    assert run.status == WorkflowStatus.FAILED
    assert tasks["failer"].status == TaskStatus.DEAD_LETTER
    [compensation_id] = [e.task_run_id for e in events if e.event_type == "SAGA_COMPENSATION_READY"]
    assert compensation_id is not None
    assert await Scheduler(database).schedule_ready_tasks() == [compensation_id]
    await execution.claim_task(compensation_id)
    await execution.complete_task(compensation_id)
    _, _, events = await snapshot(database, run_id)
    assert sum(e.event_type == "SAGA_COMPENSATION_COMPLETED" for e in events) == 1


async def test_compensation_retry_is_activated_on_failed_workflow(database: Database) -> None:
    run_id, execution, tasks, clock, _, _ = await mixed(
        database, compensation=True, child_stage="READY"
    )
    await execution.fail_task(
        tasks["failer"].id, error_type="PermanentError", error_message="terminal"
    )
    _, _, events = await snapshot(database, run_id)
    [compensation_id] = [e.task_run_id for e in events if e.event_type == "SAGA_COMPENSATION_READY"]
    assert compensation_id is not None
    await Scheduler(database).schedule_ready_tasks()
    await execution.claim_task(compensation_id)
    result = await execution.fail_task(
        compensation_id, error_type="TemporaryError", error_message="retry", retryable=True
    )
    assert result.status == TaskStatus.RETRY_WAIT and result.next_retry_at is not None
    clock.value = result.next_retry_at
    assert await RetryScheduler(database, now=clock).activate_due_tasks() == [compensation_id]
    assert await Scheduler(database).schedule_ready_tasks() == [compensation_id]
    await execution.claim_task(compensation_id)
    await execution.complete_task(compensation_id)
    run, _, events = await snapshot(database, run_id)
    assert run.remaining_tasks == 0
    assert sum(e.event_type == "SAGA_COMPENSATION_COMPLETED" for e in events) == 1


async def test_compensation_does_not_spawn_ordinary_fanout(database: Database) -> None:
    run_id = await start(
        database,
        [
            TaskDefinitionCreate(task_key="reserve", handler="noop", compensation_handler="echo"),
            TaskDefinitionCreate(
                task_key="failer", handler="noop", depends_on=["reserve"], max_attempts=1
            ),
        ],
    )
    execution = TaskExecutionService(database)
    [reserve_id] = await Scheduler(database).schedule_ready_tasks()
    await execution.claim_task(reserve_id)
    await execution.complete_task(reserve_id)
    [failer_id] = await Scheduler(database).schedule_ready_tasks()
    await execution.claim_task(failer_id)
    await execution.fail_task(failer_id, error_type="PermanentError", error_message="terminal")
    [compensation_id] = await Scheduler(database).schedule_ready_tasks()
    await execution.claim_task(compensation_id)
    await execution.complete_task(
        compensation_id, output={"dynamic_tasks": [{"id": "unexpected", "handler": "noop"}]}
    )
    run, tasks, events = await snapshot(database, run_id)
    assert len(tasks) == 3 and run.remaining_tasks == 0
    assert await Scheduler(database).schedule_ready_tasks() == []
    assert sum(e.event_type == "SAGA_COMPENSATION_COMPLETED" for e in events) == 1


async def test_stale_normal_queue_delivery_cannot_claim_on_failed_run(database: Database) -> None:
    _, execution, tasks, _, _, _ = await mixed(database, compensation=False, child_stage="QUEUED")
    await execution.fail_task(
        tasks["failer"].id, error_type="PermanentError", error_message="terminal"
    )
    with pytest.raises(InvalidStateTransitionError):
        await execution.claim_task(tasks["splitter__fanout__child"].id)


async def test_compensation_key_cannot_be_shadowed_by_an_ordinary_task(database: Database) -> None:
    run_id = await start(
        database,
        [
            TaskDefinitionCreate(task_key="reserve", handler="noop", compensation_handler="echo"),
            TaskDefinitionCreate(
                task_key="failer", handler="noop", depends_on=["reserve"], max_attempts=1
            ),
            TaskDefinitionCreate(
                task_key="reserve__compensate", handler="noop", depends_on=["failer"]
            ),
        ],
    )
    execution = TaskExecutionService(database)
    [reserve_id] = await Scheduler(database).schedule_ready_tasks()
    await execution.claim_task(reserve_id)
    await execution.complete_task(reserve_id)
    [failer_id] = await Scheduler(database).schedule_ready_tasks()
    await execution.claim_task(failer_id)
    await execution.fail_task(failer_id, error_type="PermanentError", error_message="terminal")
    _, tasks, events = await snapshot(database, run_id)
    [compensation_id] = [e.task_run_id for e in events if e.event_type == "SAGA_COMPENSATION_READY"]
    assert compensation_id != tasks["reserve__compensate"].id
    assert await Scheduler(database).schedule_ready_tasks() == [compensation_id]


@pytest.mark.parametrize("compensation", [False, True])
async def test_generated_task_keys_fit_the_persisted_key_limit(
    database: Database, compensation: bool
) -> None:
    long_key = "a" * 120
    run_id = await start(
        database,
        [
            TaskDefinitionCreate(
                task_key=long_key,
                handler="noop",
                compensation_handler="echo" if compensation else None,
            ),
            TaskDefinitionCreate(
                task_key="failer", handler="noop", depends_on=[long_key], max_attempts=1
            ),
        ],
    )
    execution = TaskExecutionService(database)
    [root_id] = await Scheduler(database).schedule_ready_tasks()
    await execution.claim_task(root_id)
    await execution.complete_task(
        root_id,
        output=None if compensation else {"dynamic_tasks": [{"id": "child", "handler": "noop"}]},
    )
    _, tasks, _ = await snapshot(database, run_id)
    if compensation:
        scheduled = await Scheduler(database).schedule_ready_tasks()
        assert scheduled == [tasks["failer"].id]
        await execution.claim_task(scheduled[0])
        await execution.fail_task(
            scheduled[0], error_type="PermanentError", error_message="terminal"
        )
        _, tasks, _ = await snapshot(database, run_id)
    assert all(len(task.task_key) <= 120 for task in tasks.values())


async def test_reaper_finishes_cancellation_after_compensation(database: Database) -> None:
    run_id, execution, tasks, clock, worker_id, _ = await mixed(
        database, compensation=True, child_stage="RUNNING"
    )
    await execution.fail_task(
        tasks["failer"].id, error_type="PermanentError", error_message="terminal"
    )
    [comp_id] = await Scheduler(database).schedule_ready_tasks()
    await execution.claim_task(comp_id)
    await execution.complete_task(comp_id)
    _, _, events = await snapshot(database, run_id)
    assert not any(e.event_type == "SAGA_COMPENSATION_COMPLETED" for e in events)
    clock.value += timedelta(seconds=10)
    reaper = LeaseReaper(database, worker_dead_after_seconds=1000, now=clock)
    assert (await reaper.reap_once()).recovered_tasks == 1
    assert (await reaper.reap_once()).recovered_tasks == 0
    run, tasks, events = await snapshot(database, run_id)
    assert tasks["splitter__fanout__child"].status == TaskStatus.CANCELLED
    assert run.remaining_tasks == 0
    assert sum(e.event_type == "SAGA_COMPENSATION_COMPLETED" for e in events) == 1
    async with database.session() as session:
        worker = await session.get(Worker, worker_id)
        assert worker is not None and worker.active_tasks == 0


async def test_compensation_failure_is_not_reported_as_success(database: Database) -> None:
    run_id, execution, tasks, _, _, _ = await mixed(
        database, compensation=True, child_stage="READY"
    )
    await execution.fail_task(
        tasks["failer"].id, error_type="PermanentError", error_message="terminal"
    )
    [comp_id] = await Scheduler(database).schedule_ready_tasks()
    await execution.claim_task(comp_id)
    await execution.fail_task(comp_id, error_type="PermanentError", error_message="cannot undo")
    run, _, events = await snapshot(database, run_id)
    assert run.status == WorkflowStatus.FAILED and run.remaining_tasks == 1
    assert sum(e.event_type == "WORKFLOW_FAILED" for e in events) == 1
    assert not any(e.event_type == "SAGA_COMPENSATION_COMPLETED" for e in events)


async def test_role_migration_backfills_creation_events(database: Database) -> None:
    run_id, execution, tasks, _, _, _ = await mixed(
        database, compensation=True, child_stage="READY"
    )
    await execution.fail_task(
        tasks["failer"].id, error_type="PermanentError", error_message="terminal"
    )
    configuration = migration_config(integration_database_url())
    await asyncio.to_thread(command.downgrade, configuration, "20260823_0011")
    await asyncio.to_thread(command.upgrade, configuration, "head")
    _, tasks, _ = await snapshot(database, run_id)
    assert tasks["splitter__compensate"].is_compensation
    assert not tasks["splitter__fanout__child"].is_compensation


async def test_role_migration_refuses_unclassified_legacy_rows(database: Database) -> None:
    run_id = await start(database, [TaskDefinitionCreate(task_key="legacy", handler="noop")])
    configuration = migration_config(integration_database_url())
    await asyncio.to_thread(command.downgrade, configuration, "20260823_0011")
    try:
        async with database.session() as session, session.begin():
            await session.execute(
                text(
                    "UPDATE task_runs SET dynamic_handler = 'unknown' WHERE workflow_run_id = :id"
                ),
                {"id": run_id},
            )
        with pytest.raises(RuntimeError, match="ambiguous legacy dynamic task"):
            await asyncio.to_thread(command.upgrade, configuration, "head")
    finally:
        async with database.session() as session, session.begin():
            await session.execute(
                text("UPDATE task_runs SET dynamic_handler = NULL WHERE workflow_run_id = :id"),
                {"id": run_id},
            )
        await asyncio.to_thread(command.upgrade, configuration, "head")
