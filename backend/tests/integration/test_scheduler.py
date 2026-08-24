import asyncio
from collections.abc import Sequence
from uuid import UUID, uuid4

import pytest
from sqlalchemy import func, select

from resilio.db.models import (
    ExecutionEvent,
    OutboxEvent,
    TaskRun,
    TaskStatus,
    WorkflowRun,
    WorkflowStatus,
)
from resilio.db.session import Database
from resilio.scheduler import Scheduler
from resilio.workflow.contracts import (
    TaskDefinitionCreate,
    WorkflowDefinitionCreate,
    WorkflowRunCreate,
)
from resilio.workflow.execution import TaskExecutionService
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


async def task_states(
    database: Database,
    workflow_run_id: UUID,
) -> dict[str, tuple[TaskStatus, int]]:
    async with database.session() as session:
        rows = (
            await session.execute(
                select(
                    TaskRun.task_key,
                    TaskRun.status,
                    TaskRun.remaining_dependencies,
                ).where(TaskRun.workflow_run_id == workflow_run_id)
            )
        ).all()
    return {
        task_key: (status, remaining_dependencies)
        for task_key, status, remaining_dependencies in rows
    }


async def test_linear_workflow_executes_in_dependency_order(database: Database) -> None:
    workflow_run_id = await create_run(
        database,
        [
            TaskDefinitionCreate(task_key="a", handler="noop"),
            TaskDefinitionCreate(task_key="b", handler="noop", depends_on=["a"]),
            TaskDefinitionCreate(task_key="c", handler="noop", depends_on=["b"]),
        ],
        name="linear",
    )
    ids = await task_ids(database, workflow_run_id)
    scheduler = Scheduler(database)
    execution = TaskExecutionService(database)

    assert await scheduler.schedule_ready_tasks() == [ids["a"]]
    await execution.claim_task(ids["a"])
    await execution.complete_task(ids["a"])
    assert (await task_states(database, workflow_run_id))["b"] == (TaskStatus.READY, 0)

    assert await scheduler.schedule_ready_tasks() == [ids["b"]]
    await execution.claim_task(ids["b"])
    await execution.complete_task(ids["b"])
    assert (await task_states(database, workflow_run_id))["c"] == (TaskStatus.READY, 0)

    assert await scheduler.schedule_ready_tasks() == [ids["c"]]
    await execution.claim_task(ids["c"])
    await execution.complete_task(ids["c"], output={"result": "done"})

    async with database.session() as session:
        workflow = await session.get(WorkflowRun, workflow_run_id)
        events = list(
            (
                await session.scalars(
                    select(ExecutionEvent.event_type)
                    .where(ExecutionEvent.workflow_run_id == workflow_run_id)
                    .order_by(ExecutionEvent.sequence)
                )
            ).all()
        )
    assert workflow is not None
    assert workflow.status == WorkflowStatus.SUCCEEDED
    assert events[-1] == "WORKFLOW_SUCCEEDED"
    assert events.count("TASK_SUCCEEDED") == 3


async def test_concurrent_schedulers_queue_each_ready_task_once(database: Database) -> None:
    task_count = 20
    workflow_run_id = await create_run(
        database,
        [
            TaskDefinitionCreate(task_key=f"root_{index}", handler="noop")
            for index in range(task_count)
        ],
        name="wide",
    )
    first_scheduler = Scheduler(database, batch_size=10)
    second_scheduler = Scheduler(database, batch_size=10)

    first_batch, second_batch = await asyncio.gather(
        first_scheduler.schedule_ready_tasks(),
        second_scheduler.schedule_ready_tasks(),
    )

    scheduled_ids = first_batch + second_batch
    assert len(scheduled_ids) == task_count
    assert len(set(scheduled_ids)) == task_count
    async with database.session() as session:
        queued = await session.scalar(
            select(func.count())
            .select_from(TaskRun)
            .where(
                TaskRun.workflow_run_id == workflow_run_id,
                TaskRun.status == TaskStatus.QUEUED,
            )
        )
        queued_events = await session.scalar(
            select(func.count())
            .select_from(ExecutionEvent)
            .where(
                ExecutionEvent.workflow_run_id == workflow_run_id,
                ExecutionEvent.event_type == "TASK_QUEUED",
            )
        )
        distinct_sequences = await session.scalar(
            select(func.count(func.distinct(ExecutionEvent.sequence))).where(
                ExecutionEvent.workflow_run_id == workflow_run_id
            )
        )
        event_count = await session.scalar(
            select(func.count())
            .select_from(ExecutionEvent)
            .where(ExecutionEvent.workflow_run_id == workflow_run_id)
        )
        outbox_count = await session.scalar(
            select(func.count())
            .select_from(OutboxEvent)
            .where(OutboxEvent.workflow_run_id == workflow_run_id)
        )
        distinct_outbox_events = await session.scalar(
            select(func.count(func.distinct(OutboxEvent.execution_event_id))).where(
                OutboxEvent.workflow_run_id == workflow_run_id
            )
        )
    assert queued == task_count
    assert queued_events == task_count
    assert distinct_sequences == event_count
    assert outbox_count == task_count
    assert distinct_outbox_events == task_count


async def test_concurrent_fan_in_completion_activates_child_once(database: Database) -> None:
    workflow_run_id = await create_run(
        database,
        [
            TaskDefinitionCreate(task_key="root", handler="noop"),
            TaskDefinitionCreate(task_key="left", handler="noop", depends_on=["root"]),
            TaskDefinitionCreate(task_key="right", handler="noop", depends_on=["root"]),
            TaskDefinitionCreate(
                task_key="join",
                handler="noop",
                depends_on=["left", "right"],
            ),
        ],
        name="fan_in",
    )
    ids = await task_ids(database, workflow_run_id)
    scheduler = Scheduler(database)
    execution = TaskExecutionService(database)

    await scheduler.schedule_ready_tasks()
    await execution.claim_task(ids["root"])
    await execution.complete_task(ids["root"])
    assert set(await scheduler.schedule_ready_tasks()) == {ids["left"], ids["right"]}
    await execution.claim_task(ids["left"])
    await execution.claim_task(ids["right"])

    await asyncio.gather(
        TaskExecutionService(database).complete_task(ids["left"]),
        TaskExecutionService(database).complete_task(ids["right"]),
    )

    states = await task_states(database, workflow_run_id)
    assert states["join"] == (TaskStatus.READY, 0)
    async with database.session() as session:
        join_ready_events = await session.scalar(
            select(func.count())
            .select_from(ExecutionEvent)
            .where(
                ExecutionEvent.workflow_run_id == workflow_run_id,
                ExecutionEvent.task_run_id == ids["join"],
                ExecutionEvent.event_type == "TASK_READY",
            )
        )
    assert join_ready_events == 1

    assert await scheduler.schedule_ready_tasks() == [ids["join"]]
    await execution.claim_task(ids["join"])
    await execution.complete_task(ids["join"])
    async with database.session() as session:
        workflow = await session.get(WorkflowRun, workflow_run_id)
    assert workflow is not None
    assert workflow.status == WorkflowStatus.SUCCEEDED


async def test_concurrent_terminal_completions_finish_workflow_once(database: Database) -> None:
    workflow_run_id = await create_run(
        database,
        [
            TaskDefinitionCreate(task_key="left", handler="noop"),
            TaskDefinitionCreate(task_key="right", handler="noop"),
        ],
        name="parallel_terminal",
    )
    ids = await task_ids(database, workflow_run_id)
    scheduler = Scheduler(database)
    execution = TaskExecutionService(database)
    assert set(await scheduler.schedule_ready_tasks()) == {ids["left"], ids["right"]}
    await execution.claim_task(ids["left"])
    await execution.claim_task(ids["right"])

    await asyncio.gather(
        TaskExecutionService(database).complete_task(ids["left"]),
        TaskExecutionService(database).complete_task(ids["right"]),
    )

    async with database.session() as session:
        workflow = await session.get(WorkflowRun, workflow_run_id)
        completion_events = await session.scalar(
            select(func.count())
            .select_from(ExecutionEvent)
            .where(
                ExecutionEvent.workflow_run_id == workflow_run_id,
                ExecutionEvent.event_type == "WORKFLOW_SUCCEEDED",
            )
        )
    assert workflow is not None
    assert workflow.status == WorkflowStatus.SUCCEEDED
    assert completion_events == 1


async def test_scheduler_ignores_blocked_and_terminal_workflows(database: Database) -> None:
    workflow_run_id = await create_run(
        database,
        [
            TaskDefinitionCreate(task_key="root", handler="noop"),
            TaskDefinitionCreate(task_key="child", handler="noop", depends_on=["root"]),
        ],
        name="terminal_filter",
    )
    async with database.session() as session:
        async with session.begin():
            workflow = await session.get(WorkflowRun, workflow_run_id)
            assert workflow is not None
            workflow.status = WorkflowStatus.FAILED

    assert await Scheduler(database).schedule_ready_tasks() == []
    states = await task_states(database, workflow_run_id)
    assert states["root"][0] == TaskStatus.READY
    assert states["child"][0] == TaskStatus.BLOCKED
