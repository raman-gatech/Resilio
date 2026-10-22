from datetime import UTC, datetime
from uuid import uuid4

import pytest
from pydantic import ValidationError

from resilio.worker.handlers import (
    HandlerContext,
    PermanentTaskError,
    RetryableTaskError,
    container_handler,
    default_handler_registry,
    fanout_handler,
)
from resilio.workflow.contracts import TaskDefinitionCreate, WorkflowScheduleCreate
from resilio.workflow.cron import CronValidationError, parse_cron


def test_parse_cron_computes_next_minute_and_step_intervals() -> None:
    every_five = parse_cron("*/5 * * * *")
    base = datetime(2026, 8, 23, 12, 2, 30, tzinfo=UTC)
    assert every_five.next_run_after(base) == datetime(2026, 8, 23, 12, 5, 0, tzinfo=UTC)

    exact_match = datetime(2026, 8, 23, 12, 5, 0, tzinfo=UTC)
    assert every_five.next_run_after(exact_match) == datetime(2026, 8, 23, 12, 10, 0, tzinfo=UTC)


def test_parse_cron_supports_ranges_lists_and_day_of_week() -> None:
    # 09:30 on Mondays (cron day_of_week=1; 2026-08-23 is Sunday, 2026-08-24 is Monday)
    monday_morning = parse_cron("30 9 * * 1")
    sunday = datetime(2026, 8, 23, 10, 0, 0, tzinfo=UTC)
    assert monday_morning.next_run_after(sunday) == datetime(2026, 8, 24, 9, 30, 0, tzinfo=UTC)

    # Sunday=7 alias in cron
    sunday_alias = parse_cron("0 18 * * 7")
    assert sunday_alias.next_run_after(sunday) == datetime(2026, 8, 23, 18, 0, 0, tzinfo=UTC)


@pytest.mark.parametrize(
    "expression",
    [
        "",
        "* * * *",
        "* * * * * *",
        "60 * * * *",
        "*/0 * * * *",
        "10-5 * * * *",
        "* 25 * * *",
        "* * 0 * *",
        "* * * 13 *",
        "* * * * 8",
    ],
)
def test_parse_cron_rejects_invalid_expressions(expression: str) -> None:
    with pytest.raises(CronValidationError):
        parse_cron(expression)


def test_workflow_schedule_and_compensation_contracts_validate() -> None:
    schedule = WorkflowScheduleCreate(
        name="hourly-rollup",
        workflow_definition_id=uuid4(),
        tenant_id=uuid4(),
        cron_expression="  0   * * * * ",
        input={"batch": "hourly"},
    )
    assert schedule.cron_expression == "0 * * * *"

    with pytest.raises(ValidationError):
        WorkflowScheduleCreate(
            name="bad-cron",
            workflow_definition_id=uuid4(),
            tenant_id=uuid4(),
            cron_expression="not-a-cron",
        )

    task_def = TaskDefinitionCreate(
        task_key="charge_card",
        handler="noop",
        compensation_handler="echo",
    )
    assert task_def.compensation_handler == "echo"


@pytest.mark.asyncio
async def test_fanout_and_container_handlers() -> None:
    registry = default_handler_registry()
    assert registry.resolve("fanout") is fanout_handler
    assert registry.resolve("container") is container_handler

    fanout_ctx = HandlerContext(
        workflow_run_id=uuid4(),
        task_run_id=uuid4(),
        task_key="split_batch",
        input_data={},
        configuration={
            "tasks": [
                {"id": "shard_0", "handler": "echo", "input": {"shard": 0}},
                {"id": "shard_1", "handler": "echo", "input": {"shard": 1}},
            ]
        },
    )
    result = await fanout_handler(fanout_ctx)
    assert len(result["dynamic_tasks"]) == 2

    bad_fanout_ctx = HandlerContext(
        workflow_run_id=uuid4(),
        task_run_id=uuid4(),
        task_key="split_batch",
        input_data={},
        configuration={"tasks": "not-a-list"},
    )
    with pytest.raises(PermanentTaskError):
        await fanout_handler(bad_fanout_ctx)

    bad_container_ctx = HandlerContext(
        workflow_run_id=uuid4(),
        task_run_id=uuid4(),
        task_key="isolated_step",
        input_data={},
        configuration={"image": ""},
    )
    with pytest.raises(PermanentTaskError):
        await container_handler(bad_container_ctx)

    missing_runtime_ctx = HandlerContext(
        workflow_run_id=uuid4(),
        task_run_id=uuid4(),
        task_key="isolated_step",
        input_data={"x": 1},
        configuration={
            "runtime": "nonexistent-container-runtime-binary",
            "image": "alpine:3.20",
            "command": ["echo", '{"ok": true}'],
        },
    )
    with pytest.raises(RetryableTaskError):
        await container_handler(missing_runtime_ctx)
