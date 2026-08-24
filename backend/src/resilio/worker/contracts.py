"""Worker registration and task-execution contracts."""

from dataclasses import dataclass
from datetime import datetime
from typing import Any
from uuid import UUID

from pydantic import BaseModel, Field

from resilio.db.models import TaskStatus, WorkerStatus


class WorkerRegistrationRequest(BaseModel):
    """Register or reconnect a stable worker identity."""

    worker_id: UUID
    hostname: str = Field(min_length=1, max_length=255)
    capacity: int = Field(ge=1, le=10_000)
    metadata: dict[str, Any] = Field(default_factory=dict)


class WorkerResponse(BaseModel):
    """Persisted worker health and capacity snapshot."""

    id: UUID
    hostname: str
    status: WorkerStatus
    registered_at: datetime
    last_heartbeat_at: datetime
    capacity: int
    active_tasks: int
    completed_tasks: int
    failed_tasks: int
    metadata: dict[str, Any]


class WorkerTaskResponse(BaseModel):
    """Current task assigned to a worker."""

    task_run_id: UUID
    workflow_run_id: UUID
    task_key: str
    status: TaskStatus
    attempt_count: int
    lease_expires_at: datetime | None


class WorkerDetailResponse(WorkerResponse):
    """Worker snapshot with its currently assigned tasks."""

    current_tasks: list[WorkerTaskResponse]


@dataclass(frozen=True)
class ClaimedTask:
    """Handler inputs returned only after an authoritative database claim."""

    task_run_id: UUID
    workflow_run_id: UUID
    task_key: str
    handler: str
    input_data: dict[str, Any]
    configuration: dict[str, Any]
    timeout_seconds: int
    attempt_number: int
    lease_token: UUID | None
    lease_expires_at: datetime | None
