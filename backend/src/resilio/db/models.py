"""Authoritative workflow-definition and execution models."""

from datetime import datetime
from enum import StrEnum
from typing import Any
from uuid import UUID, uuid4

from sqlalchemy import (
    JSON,
    Boolean,
    CheckConstraint,
    DateTime,
    Enum,
    Float,
    ForeignKey,
    ForeignKeyConstraint,
    Index,
    Integer,
    String,
    Text,
    UniqueConstraint,
    Uuid,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from resilio.db.base import Base, TimestampMixin

JSONType = JSON().with_variant(JSONB(), "postgresql")


class WorkflowStatus(StrEnum):
    """Persisted workflow-run states."""

    PENDING = "PENDING"
    RUNNING = "RUNNING"
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"
    CANCEL_REQUESTED = "CANCEL_REQUESTED"
    CANCELLED = "CANCELLED"


class TaskStatus(StrEnum):
    """Persisted task-run states."""

    BLOCKED = "BLOCKED"
    READY = "READY"
    QUEUED = "QUEUED"
    RUNNING = "RUNNING"
    RETRY_WAIT = "RETRY_WAIT"
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"
    DEAD_LETTER = "DEAD_LETTER"
    CANCEL_REQUESTED = "CANCEL_REQUESTED"
    CANCELLED = "CANCELLED"


class WorkerStatus(StrEnum):
    """Persisted worker lifecycle states."""

    ONLINE = "ONLINE"
    DRAINING = "DRAINING"
    OFFLINE = "OFFLINE"
    DEAD = "DEAD"


class AttemptStatus(StrEnum):
    """Persisted outcome of one task execution attempt."""

    RUNNING = "RUNNING"
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"
    TIMED_OUT = "TIMED_OUT"
    ABANDONED = "ABANDONED"
    CANCELLED = "CANCELLED"


class WorkflowDefinition(TimestampMixin, Base):
    """Immutable, versioned workflow definition."""

    __tablename__ = "workflow_definitions"
    __table_args__ = (
        UniqueConstraint("name", "version", name="uq_workflow_definitions_name_version"),
        CheckConstraint("version > 0", name="ck_workflow_definitions_positive_version"),
    )

    id: Mapped[UUID] = mapped_column(Uuid, primary_key=True, default=uuid4)
    name: Mapped[str] = mapped_column(String(120), nullable=False)
    version: Mapped[int] = mapped_column(Integer, nullable=False)
    description: Mapped[str | None] = mapped_column(Text)


class TaskDefinition(Base):
    """One task node belonging to an immutable workflow definition."""

    __tablename__ = "task_definitions"
    __table_args__ = (
        UniqueConstraint(
            "workflow_definition_id",
            "task_key",
            name="uq_task_definitions_workflow_key",
        ),
        CheckConstraint("timeout_seconds > 0", name="ck_task_definitions_positive_timeout"),
        CheckConstraint("max_attempts > 0", name="ck_task_definitions_positive_attempts"),
        CheckConstraint("retry_base_seconds > 0", name="ck_task_definitions_positive_retry_base"),
        CheckConstraint("retry_max_seconds > 0", name="ck_task_definitions_positive_retry_max"),
        CheckConstraint(
            "retry_max_seconds >= retry_base_seconds",
            name="ck_task_definitions_retry_max_gte_base",
        ),
        CheckConstraint(
            "retry_jitter_ratio >= 0 AND retry_jitter_ratio <= 1",
            name="ck_task_definitions_retry_jitter_range",
        ),
    )

    id: Mapped[UUID] = mapped_column(Uuid, primary_key=True, default=uuid4)
    workflow_definition_id: Mapped[UUID] = mapped_column(
        Uuid,
        ForeignKey("workflow_definitions.id", ondelete="CASCADE"),
        nullable=False,
    )
    task_key: Mapped[str] = mapped_column(String(120), nullable=False)
    handler: Mapped[str] = mapped_column(String(255), nullable=False)
    compensation_handler: Mapped[str | None] = mapped_column(String(255), nullable=True)
    timeout_seconds: Mapped[int] = mapped_column(Integer, nullable=False, default=300)
    max_attempts: Mapped[int] = mapped_column(Integer, nullable=False, default=3)
    retry_base_seconds: Mapped[int] = mapped_column(Integer, nullable=False, default=2)
    retry_max_seconds: Mapped[int] = mapped_column(Integer, nullable=False, default=300)
    retry_jitter_ratio: Mapped[float] = mapped_column(Float, nullable=False, default=0.2)
    priority: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    configuration: Mapped[dict[str, Any]] = mapped_column(JSONType, nullable=False, default=dict)


class TaskDependency(Base):
    """Directed parent-to-child edge inside one workflow definition."""

    __tablename__ = "task_dependencies"
    __table_args__ = (
        ForeignKeyConstraint(
            ["workflow_definition_id", "parent_task_key"],
            ["task_definitions.workflow_definition_id", "task_definitions.task_key"],
            name="fk_task_dependencies_parent",
            ondelete="CASCADE",
        ),
        ForeignKeyConstraint(
            ["workflow_definition_id", "child_task_key"],
            ["task_definitions.workflow_definition_id", "task_definitions.task_key"],
            name="fk_task_dependencies_child",
            ondelete="CASCADE",
        ),
        CheckConstraint("parent_task_key <> child_task_key", name="ck_task_dependencies_not_self"),
        Index("ix_task_dependencies_parent", "workflow_definition_id", "parent_task_key"),
        Index("ix_task_dependencies_child", "workflow_definition_id", "child_task_key"),
    )

    workflow_definition_id: Mapped[UUID] = mapped_column(Uuid, primary_key=True)
    parent_task_key: Mapped[str] = mapped_column(String(120), primary_key=True)
    child_task_key: Mapped[str] = mapped_column(String(120), primary_key=True)


class WorkflowRun(Base):
    """Durable execution of one exact workflow-definition version."""

    __tablename__ = "workflow_runs"
    __table_args__ = (
        CheckConstraint(
            "status IN ('PENDING', 'RUNNING', 'SUCCEEDED', 'FAILED', "
            "'CANCEL_REQUESTED', 'CANCELLED')",
            name="workflow_status",
        ),
        CheckConstraint(
            "remaining_tasks >= 0",
            name="ck_workflow_runs_remaining_tasks_nonnegative",
        ),
        Index("ix_workflow_runs_tenant_created", "tenant_id", "created_at"),
        Index("ix_workflow_runs_status", "status"),
    )

    id: Mapped[UUID] = mapped_column(Uuid, primary_key=True, default=uuid4)
    workflow_definition_id: Mapped[UUID] = mapped_column(
        Uuid,
        ForeignKey("workflow_definitions.id", ondelete="RESTRICT"),
        nullable=False,
    )
    definition_version: Mapped[int] = mapped_column(Integer, nullable=False)
    tenant_id: Mapped[UUID] = mapped_column(Uuid, nullable=False)
    status: Mapped[WorkflowStatus] = mapped_column(
        Enum(
            WorkflowStatus,
            native_enum=False,
            create_constraint=False,
            name="workflow_status",
            length=32,
        ),
        nullable=False,
    )
    next_event_sequence: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    remaining_tasks: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    input_data: Mapped[dict[str, Any]] = mapped_column("input", JSONType, nullable=False)
    trace_context: Mapped[dict[str, str]] = mapped_column(JSONType, nullable=False, default=dict)
    output_data: Mapped[dict[str, Any] | None] = mapped_column("output", JSONType)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    cancel_requested_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class TenantQuota(TimestampMixin, Base):
    """Persisted scheduling isolation limits for one tenant."""

    __tablename__ = "tenant_quotas"
    __table_args__ = (
        CheckConstraint(
            "max_running_tasks > 0",
            name="ck_tenant_quotas_running_positive",
        ),
        CheckConstraint(
            "max_queued_tasks > 0",
            name="ck_tenant_quotas_queued_positive",
        ),
    )

    tenant_id: Mapped[UUID] = mapped_column(Uuid, primary_key=True)
    max_running_tasks: Mapped[int] = mapped_column(Integer, nullable=False)
    max_queued_tasks: Mapped[int] = mapped_column(Integer, nullable=False)
    last_scheduled_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class SubmissionIdempotency(Base):
    """Tenant-scoped deduplication record for workflow submissions."""

    __tablename__ = "submission_idempotency"
    __table_args__ = (Index("ix_submission_idempotency_workflow", "workflow_run_id"),)

    tenant_id: Mapped[UUID] = mapped_column(Uuid, primary_key=True)
    idempotency_key: Mapped[str] = mapped_column(String(255), primary_key=True)
    request_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    workflow_run_id: Mapped[UUID] = mapped_column(
        Uuid,
        ForeignKey("workflow_runs.id", ondelete="CASCADE"),
        nullable=False,
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


class TaskRun(TimestampMixin, Base):
    """Durable execution state for one task in a workflow run."""

    __tablename__ = "task_runs"
    __table_args__ = (
        CheckConstraint(
            "status IN ('BLOCKED', 'READY', 'QUEUED', 'RUNNING', 'RETRY_WAIT', "
            "'SUCCEEDED', 'FAILED', 'DEAD_LETTER', 'CANCEL_REQUESTED', 'CANCELLED')",
            name="task_status",
        ),
        UniqueConstraint("workflow_run_id", "task_key", name="uq_task_runs_workflow_key"),
        CheckConstraint(
            "remaining_dependencies >= 0", name="ck_task_runs_dependencies_nonnegative"
        ),
        CheckConstraint("attempt_count >= 0", name="ck_task_runs_attempts_nonnegative"),
        CheckConstraint("max_attempts > 0", name="ck_task_runs_max_attempts_positive"),
        CheckConstraint(
            "(lease_token IS NULL) = (lease_expires_at IS NULL)",
            name="ck_task_runs_lease_pair",
        ),
        CheckConstraint(
            "NOT is_compensation OR dynamic_handler IS NOT NULL",
            name="ck_task_runs_compensation_handler",
        ),
        Index("ix_task_runs_status_retry", "status", "next_retry_at"),
        Index("ix_task_runs_scheduling", "status", "priority", "created_at"),
        Index("ix_task_runs_workflow", "workflow_run_id"),
        Index("ix_task_runs_lease_expiry", "lease_expires_at"),
    )

    id: Mapped[UUID] = mapped_column(Uuid, primary_key=True, default=uuid4)
    workflow_run_id: Mapped[UUID] = mapped_column(
        Uuid,
        ForeignKey("workflow_runs.id", ondelete="CASCADE"),
        nullable=False,
    )
    task_definition_id: Mapped[UUID] = mapped_column(
        Uuid,
        ForeignKey("task_definitions.id", ondelete="RESTRICT"),
        nullable=False,
    )
    task_key: Mapped[str] = mapped_column(String(120), nullable=False)
    dynamic_handler: Mapped[str | None] = mapped_column(String(255), nullable=True)
    is_compensation: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=False, server_default=text("false")
    )
    status: Mapped[TaskStatus] = mapped_column(
        Enum(
            TaskStatus,
            native_enum=False,
            create_constraint=False,
            name="task_status",
            length=32,
        ),
        nullable=False,
    )
    priority: Mapped[int] = mapped_column(Integer, nullable=False)
    remaining_dependencies: Mapped[int] = mapped_column(Integer, nullable=False)
    attempt_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    max_attempts: Mapped[int] = mapped_column(Integer, nullable=False)
    next_retry_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    queued_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    lease_token: Mapped[UUID | None] = mapped_column(Uuid)
    lease_expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    assigned_worker_id: Mapped[UUID | None] = mapped_column(
        Uuid,
        ForeignKey("workers.id", ondelete="SET NULL"),
    )
    input_data: Mapped[dict[str, Any]] = mapped_column("input", JSONType, nullable=False)
    output_data: Mapped[dict[str, Any] | None] = mapped_column("output", JSONType)
    error: Mapped[dict[str, Any] | None] = mapped_column(JSONType)


class TaskAttempt(Base):
    """Immutable-identity history row for one task execution attempt."""

    __tablename__ = "task_attempts"
    __table_args__ = (
        CheckConstraint(
            "status IN ('RUNNING', 'SUCCEEDED', 'FAILED', 'TIMED_OUT', 'ABANDONED', 'CANCELLED')",
            name="attempt_status",
        ),
        CheckConstraint("attempt_number > 0", name="ck_task_attempts_number_positive"),
        UniqueConstraint("task_run_id", "attempt_number", name="uq_task_attempts_run_number"),
        Index("ix_task_attempts_task_started", "task_run_id", "started_at"),
    )

    id: Mapped[UUID] = mapped_column(Uuid, primary_key=True, default=uuid4)
    task_run_id: Mapped[UUID] = mapped_column(
        Uuid,
        ForeignKey("task_runs.id", ondelete="CASCADE"),
        nullable=False,
    )
    attempt_number: Mapped[int] = mapped_column(Integer, nullable=False)
    worker_id: Mapped[UUID | None] = mapped_column(
        Uuid,
        ForeignKey("workers.id", ondelete="SET NULL"),
    )
    lease_token: Mapped[UUID | None] = mapped_column(Uuid)
    status: Mapped[AttemptStatus] = mapped_column(
        Enum(
            AttemptStatus,
            native_enum=False,
            create_constraint=False,
            name="attempt_status",
            length=32,
        ),
        nullable=False,
    )
    started_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    retryable: Mapped[bool | None] = mapped_column(nullable=True)
    output_data: Mapped[dict[str, Any] | None] = mapped_column("output", JSONType)
    error: Mapped[dict[str, Any] | None] = mapped_column(JSONType)


class ExecutionEvent(Base):
    """Append-only workflow and task transition history."""

    __tablename__ = "execution_events"
    __table_args__ = (
        UniqueConstraint(
            "workflow_run_id",
            "sequence",
            name="uq_execution_events_workflow_sequence",
        ),
        Index("ix_execution_events_workflow_timestamp", "workflow_run_id", "timestamp"),
        Index("ix_execution_events_task_timestamp", "task_run_id", "timestamp"),
        Index("ix_execution_events_stream", "timestamp", "workflow_run_id", "sequence"),
    )

    id: Mapped[UUID] = mapped_column(Uuid, primary_key=True, default=uuid4)
    workflow_run_id: Mapped[UUID] = mapped_column(
        Uuid,
        ForeignKey("workflow_runs.id", ondelete="CASCADE"),
        nullable=False,
    )
    task_run_id: Mapped[UUID | None] = mapped_column(
        Uuid,
        ForeignKey("task_runs.id", ondelete="CASCADE"),
    )
    sequence: Mapped[int] = mapped_column(Integer, nullable=False)
    event_type: Mapped[str] = mapped_column(String(80), nullable=False)
    metadata_: Mapped[dict[str, Any]] = mapped_column(
        "metadata", JSONType, nullable=False, default=dict
    )
    timestamp: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


class OutboxEvent(Base):
    """Durable transport publication created with its authoritative state change."""

    __tablename__ = "outbox_events"
    __table_args__ = (
        UniqueConstraint("execution_event_id", name="uq_outbox_events_execution_event"),
        CheckConstraint(
            "publication_attempts >= 0",
            name="ck_outbox_events_attempts_nonnegative",
        ),
        Index(
            "ix_outbox_events_unpublished",
            "created_at",
            "id",
            postgresql_where=text("published_at IS NULL"),
        ),
        Index("ix_outbox_events_task", "task_run_id"),
    )

    id: Mapped[UUID] = mapped_column(Uuid, primary_key=True, default=uuid4)
    execution_event_id: Mapped[UUID] = mapped_column(
        Uuid,
        ForeignKey("execution_events.id", ondelete="CASCADE"),
        nullable=False,
    )
    workflow_run_id: Mapped[UUID] = mapped_column(
        Uuid,
        ForeignKey("workflow_runs.id", ondelete="CASCADE"),
        nullable=False,
    )
    task_run_id: Mapped[UUID] = mapped_column(
        Uuid,
        ForeignKey("task_runs.id", ondelete="CASCADE"),
        nullable=False,
    )
    event_type: Mapped[str] = mapped_column(String(80), nullable=False)
    payload: Mapped[dict[str, Any]] = mapped_column(JSONType, nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    publication_attempts: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    last_attempt_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    published_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    transport_message_id: Mapped[str | None] = mapped_column(String(128))
    last_error: Mapped[str | None] = mapped_column(Text)


class Worker(Base):
    """Registered distributed execution worker and its capacity counters."""

    __tablename__ = "workers"
    __table_args__ = (
        CheckConstraint(
            "status IN ('ONLINE', 'DRAINING', 'OFFLINE', 'DEAD')",
            name="worker_status",
        ),
        CheckConstraint("capacity > 0", name="ck_workers_capacity_positive"),
        CheckConstraint("active_tasks >= 0", name="ck_workers_active_nonnegative"),
        CheckConstraint("active_tasks <= capacity", name="ck_workers_active_within_capacity"),
        CheckConstraint("completed_tasks >= 0", name="ck_workers_completed_nonnegative"),
        CheckConstraint("failed_tasks >= 0", name="ck_workers_failed_nonnegative"),
        Index("ix_workers_status_heartbeat", "status", "last_heartbeat_at"),
    )

    id: Mapped[UUID] = mapped_column(Uuid, primary_key=True, default=uuid4)
    hostname: Mapped[str] = mapped_column(String(255), nullable=False)
    status: Mapped[WorkerStatus] = mapped_column(
        Enum(
            WorkerStatus,
            native_enum=False,
            create_constraint=False,
            name="worker_status",
            length=32,
        ),
        nullable=False,
    )
    registered_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    last_heartbeat_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    capacity: Mapped[int] = mapped_column(Integer, nullable=False)
    active_tasks: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    completed_tasks: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    failed_tasks: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    metadata_: Mapped[dict[str, Any]] = mapped_column(
        "metadata", JSONType, nullable=False, default=dict
    )


class WorkflowSchedule(TimestampMixin, Base):
    """Durable recurring cron schedule that triggers immutable workflow runs."""

    __tablename__ = "workflow_schedules"
    __table_args__ = (
        UniqueConstraint("tenant_id", "name", name="uq_workflow_schedules_tenant_name"),
        Index("ix_workflow_schedules_due", "enabled", "next_run_at"),
    )

    id: Mapped[UUID] = mapped_column(Uuid, primary_key=True, default=uuid4)
    name: Mapped[str] = mapped_column(String(120), nullable=False)
    workflow_definition_id: Mapped[UUID] = mapped_column(
        Uuid,
        ForeignKey("workflow_definitions.id", ondelete="CASCADE"),
        nullable=False,
    )
    tenant_id: Mapped[UUID] = mapped_column(Uuid, nullable=False)
    cron_expression: Mapped[str] = mapped_column(String(120), nullable=False)
    input_data: Mapped[dict[str, Any]] = mapped_column(
        "input", JSONType, nullable=False, default=dict
    )
    enabled: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    next_run_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    last_run_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_workflow_run_id: Mapped[UUID | None] = mapped_column(
        Uuid,
        ForeignKey("workflow_runs.id", ondelete="SET NULL"),
    )
