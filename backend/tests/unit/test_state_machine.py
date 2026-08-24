from datetime import UTC, datetime
from uuid import uuid4

import pytest

from resilio.db.models import TaskRun, TaskStatus, WorkflowRun, WorkflowStatus
from resilio.workflow.state_machine import (
    TASK_TRANSITIONS,
    WORKFLOW_TRANSITIONS,
    InvalidStateTransitionError,
    transition_task,
    transition_workflow,
)


def task_run(status: TaskStatus) -> TaskRun:
    return TaskRun(
        id=uuid4(),
        workflow_run_id=uuid4(),
        task_definition_id=uuid4(),
        task_key="task",
        status=status,
        priority=0,
        remaining_dependencies=0,
        attempt_count=0,
        max_attempts=3,
        input_data={},
    )


def workflow_run(status: WorkflowStatus) -> WorkflowRun:
    return WorkflowRun(
        id=uuid4(),
        workflow_definition_id=uuid4(),
        definition_version=1,
        tenant_id=uuid4(),
        status=status,
        next_event_sequence=0,
        input_data={},
        created_at=datetime.now(UTC),
    )


@pytest.mark.parametrize(
    ("current", "target"),
    [(current, target) for current, targets in TASK_TRANSITIONS.items() for target in targets],
)
def test_every_declared_task_transition_is_allowed(
    current: TaskStatus,
    target: TaskStatus,
) -> None:
    task = task_run(current)

    transition_task(task, target)

    assert task.status == target


@pytest.mark.parametrize(
    ("current", "target"),
    [
        (TaskStatus.SUCCEEDED, TaskStatus.RUNNING),
        (TaskStatus.FAILED, TaskStatus.READY),
        (TaskStatus.DEAD_LETTER, TaskStatus.QUEUED),
        (TaskStatus.CANCELLED, TaskStatus.RUNNING),
        (TaskStatus.BLOCKED, TaskStatus.SUCCEEDED),
    ],
)
def test_invalid_task_transition_is_rejected_without_mutation(
    current: TaskStatus,
    target: TaskStatus,
) -> None:
    task = task_run(current)

    with pytest.raises(InvalidStateTransitionError):
        transition_task(task, target)

    assert task.status == current


@pytest.mark.parametrize(
    ("current", "target"),
    [(current, target) for current, targets in WORKFLOW_TRANSITIONS.items() for target in targets],
)
def test_every_declared_workflow_transition_is_allowed(
    current: WorkflowStatus,
    target: WorkflowStatus,
) -> None:
    workflow = workflow_run(current)

    transition_workflow(workflow, target)

    assert workflow.status == target


@pytest.mark.parametrize(
    "terminal_status",
    [WorkflowStatus.SUCCEEDED, WorkflowStatus.FAILED, WorkflowStatus.CANCELLED],
)
def test_terminal_workflow_cannot_restart(terminal_status: WorkflowStatus) -> None:
    workflow = workflow_run(terminal_status)

    with pytest.raises(InvalidStateTransitionError):
        transition_workflow(workflow, WorkflowStatus.RUNNING)

    assert workflow.status == terminal_status
