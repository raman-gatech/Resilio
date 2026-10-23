"""Public contracts for measured operations-console summaries."""

from datetime import datetime
from uuid import UUID

from pydantic import BaseModel, Field


class OperationsActivityPoint(BaseModel):
    """Five-minute durable task activity bucket."""

    timestamp: datetime
    queued: int
    completed: int
    failed: int


class OperationsSummaryResponse(BaseModel):
    """Current durable control-plane rollup."""

    running_workflows: int
    queued_tasks: int
    active_workers: int
    failed_tasks: int
    tasks_per_second: float
    scheduling_latency_p95_ms: float | None
    retry_count: int
    queue_depth: int
    total_workflows: int
    total_tasks: int
    generated_at: datetime
    activity: list[OperationsActivityPoint]


class DemoBurstRequest(BaseModel):
    """Parameters for triggering an interactive multi-tenant demo workload burst."""

    runs_per_template: int = Field(default=2, ge=1, le=20)


class DemoBurstResponse(BaseModel):
    """Summary of workflow runs materialized by a demo burst."""

    workflow_runs_created: int
    total_tasks_created: int
    workflow_run_ids: list[UUID]
