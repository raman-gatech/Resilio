"""Transactional append-only execution-event allocation."""

from typing import Any
from uuid import UUID, uuid4

from sqlalchemy import update
from sqlalchemy.ext.asyncio import AsyncSession

from resilio.db.models import ExecutionEvent, WorkflowRun


async def append_execution_event(
    session: AsyncSession,
    *,
    workflow_run_id: UUID,
    event_type: str,
    task_run_id: UUID | None = None,
    metadata: dict[str, Any] | None = None,
) -> ExecutionEvent:
    """Atomically reserve a workflow-local sequence and append its event."""

    next_sequence = await session.scalar(
        update(WorkflowRun)
        .where(WorkflowRun.id == workflow_run_id)
        .values(next_event_sequence=WorkflowRun.next_event_sequence + 1)
        .returning(WorkflowRun.next_event_sequence)
        .execution_options(synchronize_session=False)
    )
    if next_sequence is None:
        raise LookupError(f"Workflow run '{workflow_run_id}' was not found")

    event = ExecutionEvent(
        id=uuid4(),
        workflow_run_id=workflow_run_id,
        task_run_id=task_run_id,
        sequence=next_sequence - 1,
        event_type=event_type,
        metadata_=metadata or {},
    )
    session.add(event)
    return event
