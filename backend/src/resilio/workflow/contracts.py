"""Versioned public request and response contracts for workflows."""

from datetime import datetime
from typing import Any
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from resilio.db.models import AttemptStatus, TaskStatus, WorkflowStatus
from resilio.workflow.cron import CronValidationError, parse_cron

TASK_KEY_PATTERN = r"^[A-Za-z][A-Za-z0-9_-]{0,119}$"
HANDLER_PATTERN = r"^[A-Za-z][A-Za-z0-9_.:-]{0,254}$"


class TaskDefinitionCreate(BaseModel):
    """One task node in a submitted workflow definition."""

    model_config = ConfigDict(populate_by_name=True)

    task_key: str = Field(alias="id", min_length=1, max_length=120, pattern=TASK_KEY_PATTERN)
    handler: str = Field(min_length=1, max_length=255, pattern=HANDLER_PATTERN)
    compensation_handler: str | None = Field(
        default=None, min_length=1, max_length=255, pattern=HANDLER_PATTERN
    )
    depends_on: list[str] = Field(default_factory=list, max_length=1_000)
    timeout_seconds: int = Field(default=300, ge=1, le=86_400)
    max_attempts: int = Field(default=3, ge=1, le=100)
    retry_base_seconds: int = Field(default=2, ge=1, le=86_400)
    retry_max_seconds: int = Field(default=300, ge=1, le=604_800)
    retry_jitter_ratio: float = Field(default=0.2, ge=0, le=1)
    priority: int = Field(default=0, ge=-1_000_000, le=1_000_000)
    configuration: dict[str, Any] = Field(default_factory=dict)

    @model_validator(mode="after")
    def retry_max_covers_base(self) -> "TaskDefinitionCreate":
        if self.retry_max_seconds < self.retry_base_seconds:
            raise ValueError("retry_max_seconds must be at least retry_base_seconds")
        return self


class WorkflowDefinitionCreate(BaseModel):
    """A new immutable version of a named workflow."""

    name: str = Field(min_length=1, max_length=120, pattern=TASK_KEY_PATTERN)
    description: str | None = Field(default=None, max_length=10_000)
    tasks: list[TaskDefinitionCreate] = Field(min_length=1, max_length=10_000)


class DagAnalysisResponse(BaseModel):
    """Graph properties returned after successful validation."""

    task_count: int
    dependency_count: int
    maximum_parallelism: int = Field(
        description="Largest topological level; not a maximum-concurrency estimate"
    )
    topological_order: list[str]


class TaskDefinitionResponse(BaseModel):
    """Persisted task definition represented with its public task ID."""

    id: str
    handler: str
    compensation_handler: str | None = None
    depends_on: list[str]
    timeout_seconds: int
    max_attempts: int
    retry_base_seconds: int
    retry_max_seconds: int
    retry_jitter_ratio: float
    priority: int
    configuration: dict[str, Any]


class WorkflowDefinitionResponse(BaseModel):
    """One exact, immutable workflow-definition version."""

    id: UUID
    name: str
    version: int
    description: str | None
    tasks: list[TaskDefinitionResponse]
    analysis: DagAnalysisResponse
    created_at: datetime


class WorkflowDefinitionSummaryResponse(BaseModel):
    """Compact immutable definition snapshot for operational collections."""

    id: UUID
    name: str
    version: int
    description: str | None
    task_count: int
    created_at: datetime


class WorkflowRunCreate(BaseModel):
    """Start a durable execution of one exact workflow definition."""

    workflow_definition_id: UUID
    tenant_id: UUID
    input: dict[str, Any] = Field(default_factory=dict)


class WorkflowRunResponse(BaseModel):
    """Workflow-run state returned by create and read APIs."""

    workflow_run_id: UUID
    workflow_definition_id: UUID
    definition_version: int
    tenant_id: UUID
    status: WorkflowStatus
    input: dict[str, Any]
    created_at: datetime
    started_at: datetime | None
    finished_at: datetime | None


class WorkflowRunSummaryResponse(WorkflowRunResponse):
    """Run snapshot enriched with definition and task-state rollups."""

    definition_name: str
    task_count: int
    completed_task_count: int
    active_task_count: int
    failed_task_count: int


class TaskRunResponse(BaseModel):
    """Current state of one task run."""

    task_run_id: UUID
    task_key: str
    status: TaskStatus
    priority: int
    remaining_dependencies: int
    attempt_count: int
    max_attempts: int
    assigned_worker_id: UUID | None
    lease_expires_at: datetime | None
    next_retry_at: datetime | None
    error: dict[str, Any] | None
    started_at: datetime | None
    completed_at: datetime | None
    created_at: datetime


class ExecutionEventResponse(BaseModel):
    """One append-only workflow execution-history event."""

    id: UUID
    workflow_run_id: UUID
    task_run_id: UUID | None
    sequence: int
    event_type: str
    metadata: dict[str, Any]
    timestamp: datetime


class LiveEventEnvelope(BaseModel):
    """Versioned WebSocket envelope carrying one durable execution event."""

    schema_version: str = "1.0"
    type: str = "execution_event"
    event: ExecutionEventResponse


class TaskAttemptResponse(BaseModel):
    """Durable history for one execution attempt."""

    id: UUID
    task_run_id: UUID
    attempt_number: int
    worker_id: UUID | None
    status: AttemptStatus
    started_at: datetime
    completed_at: datetime | None
    retryable: bool | None
    output: dict[str, Any] | None
    error: dict[str, Any] | None


class DeadLetterTaskResponse(BaseModel):
    """Operational snapshot of an exhausted task."""

    task_run_id: UUID
    workflow_run_id: UUID
    task_key: str
    attempt_count: int
    max_attempts: int
    error: dict[str, Any] | None
    completed_at: datetime | None


class TenantQuotaUpdate(BaseModel):
    """Administrative tenant scheduling limits."""

    max_running_tasks: int = Field(ge=1, le=1_000_000)
    max_queued_tasks: int = Field(ge=1, le=10_000_000)


class TenantQuotaResponse(TenantQuotaUpdate):
    """Persisted tenant scheduling limits."""

    tenant_id: UUID
    created_at: datetime
    updated_at: datetime


class WorkflowScheduleCreate(BaseModel):
    """Create a durable recurring cron schedule."""

    name: str = Field(min_length=1, max_length=120, pattern=TASK_KEY_PATTERN)
    workflow_definition_id: UUID
    tenant_id: UUID
    cron_expression: str = Field(min_length=9, max_length=120)
    input: dict[str, Any] = Field(default_factory=dict)
    enabled: bool = True

    @field_validator("cron_expression")
    @classmethod
    def validate_cron(cls, value: str) -> str:
        try:
            return parse_cron(value).expression
        except CronValidationError as exc:
            raise ValueError(str(exc)) from exc


class WorkflowScheduleResponse(BaseModel):
    """Persisted cron schedule state."""

    id: UUID
    name: str
    workflow_definition_id: UUID
    tenant_id: UUID
    cron_expression: str
    input: dict[str, Any]
    enabled: bool
    next_run_at: datetime
    last_run_at: datetime | None
    last_workflow_run_id: UUID | None
    created_at: datetime
    updated_at: datetime
