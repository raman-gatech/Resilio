"""Workflow lifecycle errors translated by the API boundary."""

from uuid import UUID


class WorkflowDefinitionNotFoundError(LookupError):
    """Requested workflow definition does not exist."""

    def __init__(self, definition_id: UUID) -> None:
        super().__init__(f"Workflow definition '{definition_id}' was not found")
        self.definition_id = definition_id


class WorkflowRunNotFoundError(LookupError):
    """Requested workflow run does not exist."""

    def __init__(self, workflow_run_id: UUID) -> None:
        super().__init__(f"Workflow run '{workflow_run_id}' was not found")
        self.workflow_run_id = workflow_run_id


class TaskRunNotFoundError(LookupError):
    """Requested task run does not exist."""

    def __init__(self, task_run_id: UUID) -> None:
        super().__init__(f"Task run '{task_run_id}' was not found")
        self.task_run_id = task_run_id


class DeadLetterRetryConflictError(ValueError):
    """A manual retry targets a task that is not dead-lettered."""

    def __init__(self, task_run_id: UUID) -> None:
        super().__init__(f"Task run '{task_run_id}' is not in DEAD_LETTER")
        self.task_run_id = task_run_id


class IdempotencyConflictError(ValueError):
    """An idempotency key is reused for a different submission."""


class SubmissionOverloadedError(RuntimeError):
    """Global durable task backlog cannot admit a new workflow."""


class WorkflowCancellationConflictError(ValueError):
    """Cancellation targets a terminal non-cancelled workflow."""


class WorkflowScheduleNotFoundError(LookupError):
    """Requested workflow schedule does not exist."""

    def __init__(self, schedule_id: UUID) -> None:
        super().__init__(f"Workflow schedule '{schedule_id}' was not found")
        self.schedule_id = schedule_id


class WorkflowScheduleConflictError(ValueError):
    """A schedule name already exists for the given tenant."""
