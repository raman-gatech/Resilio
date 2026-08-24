"""Public contracts for measured operations-console summaries."""

from datetime import datetime

from pydantic import BaseModel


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
