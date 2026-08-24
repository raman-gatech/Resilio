"""Explicit workflow and task state-transition rules."""

from dataclasses import dataclass
from enum import StrEnum

from resilio.db.models import TaskRun, TaskStatus, WorkflowRun, WorkflowStatus


class EntityKind(StrEnum):
    """Stateful aggregate kinds used in transition errors."""

    WORKFLOW = "workflow"
    TASK = "task"


@dataclass
class InvalidStateTransitionError(ValueError):
    """A forbidden transition that must abort its transaction."""

    entity: EntityKind
    current: str
    target: str

    def __str__(self) -> str:
        return f"Cannot transition {self.entity} from {self.current} to {self.target}"


WORKFLOW_TRANSITIONS: dict[WorkflowStatus, frozenset[WorkflowStatus]] = {
    WorkflowStatus.PENDING: frozenset({WorkflowStatus.RUNNING, WorkflowStatus.CANCEL_REQUESTED}),
    WorkflowStatus.RUNNING: frozenset(
        {
            WorkflowStatus.SUCCEEDED,
            WorkflowStatus.FAILED,
            WorkflowStatus.CANCEL_REQUESTED,
        }
    ),
    WorkflowStatus.CANCEL_REQUESTED: frozenset({WorkflowStatus.CANCELLED}),
    WorkflowStatus.SUCCEEDED: frozenset(),
    WorkflowStatus.FAILED: frozenset(),
    WorkflowStatus.CANCELLED: frozenset(),
}

TASK_TRANSITIONS: dict[TaskStatus, frozenset[TaskStatus]] = {
    TaskStatus.BLOCKED: frozenset({TaskStatus.READY, TaskStatus.CANCEL_REQUESTED}),
    TaskStatus.READY: frozenset({TaskStatus.QUEUED, TaskStatus.CANCEL_REQUESTED}),
    TaskStatus.QUEUED: frozenset(
        {TaskStatus.RUNNING, TaskStatus.READY, TaskStatus.CANCEL_REQUESTED}
    ),
    TaskStatus.RUNNING: frozenset(
        {
            TaskStatus.READY,
            TaskStatus.SUCCEEDED,
            TaskStatus.RETRY_WAIT,
            TaskStatus.FAILED,
            TaskStatus.DEAD_LETTER,
            TaskStatus.CANCEL_REQUESTED,
        }
    ),
    TaskStatus.RETRY_WAIT: frozenset({TaskStatus.READY, TaskStatus.CANCEL_REQUESTED}),
    TaskStatus.CANCEL_REQUESTED: frozenset({TaskStatus.CANCELLED}),
    TaskStatus.SUCCEEDED: frozenset(),
    TaskStatus.FAILED: frozenset(),
    TaskStatus.DEAD_LETTER: frozenset(),
    TaskStatus.CANCELLED: frozenset(),
}


def transition_workflow(workflow_run: WorkflowRun, target: WorkflowStatus) -> None:
    """Apply an allowed workflow transition or raise without mutation."""

    if target not in WORKFLOW_TRANSITIONS[workflow_run.status]:
        raise InvalidStateTransitionError(
            EntityKind.WORKFLOW,
            workflow_run.status,
            target,
        )
    workflow_run.status = target


def transition_task(task_run: TaskRun, target: TaskStatus) -> None:
    """Apply an allowed task transition or raise without mutation."""

    if target not in TASK_TRANSITIONS[task_run.status]:
        raise InvalidStateTransitionError(
            EntityKind.TASK,
            task_run.status,
            target,
        )
    task_run.status = target
