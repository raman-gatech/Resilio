"""Create durable workflow definitions and execution state.

Revision ID: 20260823_0001
Revises:
Create Date: 2026-08-23
"""

from collections.abc import Sequence

import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

from alembic import op

revision: str = "20260823_0001"
down_revision: str | None = None
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

workflow_status = sa.Enum(
    "PENDING",
    "RUNNING",
    "SUCCEEDED",
    "FAILED",
    "CANCEL_REQUESTED",
    "CANCELLED",
    name="workflow_status",
    native_enum=False,
    create_constraint=True,
    length=32,
)
task_status = sa.Enum(
    "BLOCKED",
    "READY",
    "QUEUED",
    "RUNNING",
    "RETRY_WAIT",
    "SUCCEEDED",
    "FAILED",
    "DEAD_LETTER",
    "CANCEL_REQUESTED",
    "CANCELLED",
    name="task_status",
    native_enum=False,
    create_constraint=True,
    length=32,
)


def upgrade() -> None:
    """Create the initial workflow schema."""

    op.create_table(
        "workflow_definitions",
        sa.Column("id", sa.Uuid(), nullable=False),
        sa.Column("name", sa.String(length=120), nullable=False),
        sa.Column("version", sa.Integer(), nullable=False),
        sa.Column("description", sa.Text(), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.CheckConstraint("version > 0", name="ck_workflow_definitions_positive_version"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("name", "version", name="uq_workflow_definitions_name_version"),
    )
    op.create_table(
        "task_definitions",
        sa.Column("id", sa.Uuid(), nullable=False),
        sa.Column("workflow_definition_id", sa.Uuid(), nullable=False),
        sa.Column("task_key", sa.String(length=120), nullable=False),
        sa.Column("handler", sa.String(length=255), nullable=False),
        sa.Column("timeout_seconds", sa.Integer(), nullable=False),
        sa.Column("max_attempts", sa.Integer(), nullable=False),
        sa.Column("retry_base_seconds", sa.Integer(), nullable=False),
        sa.Column("priority", sa.Integer(), nullable=False),
        sa.Column(
            "configuration",
            postgresql.JSONB(astext_type=sa.Text()),
            nullable=False,
        ),
        sa.CheckConstraint("max_attempts > 0", name="ck_task_definitions_positive_attempts"),
        sa.CheckConstraint(
            "retry_base_seconds > 0", name="ck_task_definitions_positive_retry_base"
        ),
        sa.CheckConstraint("timeout_seconds > 0", name="ck_task_definitions_positive_timeout"),
        sa.ForeignKeyConstraint(
            ["workflow_definition_id"],
            ["workflow_definitions.id"],
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint(
            "workflow_definition_id",
            "task_key",
            name="uq_task_definitions_workflow_key",
        ),
    )
    op.create_table(
        "task_dependencies",
        sa.Column("workflow_definition_id", sa.Uuid(), nullable=False),
        sa.Column("parent_task_key", sa.String(length=120), nullable=False),
        sa.Column("child_task_key", sa.String(length=120), nullable=False),
        sa.CheckConstraint(
            "parent_task_key <> child_task_key", name="ck_task_dependencies_not_self"
        ),
        sa.ForeignKeyConstraint(
            ["workflow_definition_id", "child_task_key"],
            ["task_definitions.workflow_definition_id", "task_definitions.task_key"],
            name="fk_task_dependencies_child",
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["workflow_definition_id", "parent_task_key"],
            ["task_definitions.workflow_definition_id", "task_definitions.task_key"],
            name="fk_task_dependencies_parent",
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint(
            "workflow_definition_id",
            "parent_task_key",
            "child_task_key",
        ),
    )
    op.create_index(
        "ix_task_dependencies_child",
        "task_dependencies",
        ["workflow_definition_id", "child_task_key"],
    )
    op.create_index(
        "ix_task_dependencies_parent",
        "task_dependencies",
        ["workflow_definition_id", "parent_task_key"],
    )
    op.create_table(
        "workflow_runs",
        sa.Column("id", sa.Uuid(), nullable=False),
        sa.Column("workflow_definition_id", sa.Uuid(), nullable=False),
        sa.Column("definition_version", sa.Integer(), nullable=False),
        sa.Column("tenant_id", sa.Uuid(), nullable=False),
        sa.Column("status", workflow_status, nullable=False),
        sa.Column("input", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("output", postgresql.JSONB(astext_type=sa.Text()), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column("started_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("finished_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("cancel_requested_at", sa.DateTime(timezone=True), nullable=True),
        sa.ForeignKeyConstraint(
            ["workflow_definition_id"],
            ["workflow_definitions.id"],
            ondelete="RESTRICT",
        ),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index("ix_workflow_runs_status", "workflow_runs", ["status"])
    op.create_index(
        "ix_workflow_runs_tenant_created",
        "workflow_runs",
        ["tenant_id", "created_at"],
    )
    op.create_table(
        "task_runs",
        sa.Column("id", sa.Uuid(), nullable=False),
        sa.Column("workflow_run_id", sa.Uuid(), nullable=False),
        sa.Column("task_definition_id", sa.Uuid(), nullable=False),
        sa.Column("task_key", sa.String(length=120), nullable=False),
        sa.Column("status", task_status, nullable=False),
        sa.Column("priority", sa.Integer(), nullable=False),
        sa.Column("remaining_dependencies", sa.Integer(), nullable=False),
        sa.Column("attempt_count", sa.Integer(), nullable=False),
        sa.Column("max_attempts", sa.Integer(), nullable=False),
        sa.Column("next_retry_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("queued_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("started_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("completed_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("lease_token", sa.Uuid(), nullable=True),
        sa.Column("lease_expires_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("assigned_worker_id", sa.Uuid(), nullable=True),
        sa.Column("input", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("output", postgresql.JSONB(astext_type=sa.Text()), nullable=True),
        sa.Column("error", postgresql.JSONB(astext_type=sa.Text()), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.CheckConstraint("attempt_count >= 0", name="ck_task_runs_attempts_nonnegative"),
        sa.CheckConstraint(
            "remaining_dependencies >= 0", name="ck_task_runs_dependencies_nonnegative"
        ),
        sa.CheckConstraint("max_attempts > 0", name="ck_task_runs_max_attempts_positive"),
        sa.ForeignKeyConstraint(
            ["task_definition_id"],
            ["task_definitions.id"],
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["workflow_run_id"],
            ["workflow_runs.id"],
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("workflow_run_id", "task_key", name="uq_task_runs_workflow_key"),
    )
    op.create_index("ix_task_runs_lease_expiry", "task_runs", ["lease_expires_at"])
    op.create_index(
        "ix_task_runs_scheduling",
        "task_runs",
        ["status", "priority", "created_at"],
    )
    op.create_index("ix_task_runs_status_retry", "task_runs", ["status", "next_retry_at"])
    op.create_index("ix_task_runs_workflow", "task_runs", ["workflow_run_id"])
    op.create_table(
        "execution_events",
        sa.Column("id", sa.Uuid(), nullable=False),
        sa.Column("workflow_run_id", sa.Uuid(), nullable=False),
        sa.Column("task_run_id", sa.Uuid(), nullable=True),
        sa.Column("event_type", sa.String(length=80), nullable=False),
        sa.Column("metadata", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column(
            "timestamp",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.ForeignKeyConstraint(
            ["task_run_id"],
            ["task_runs.id"],
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["workflow_run_id"],
            ["workflow_runs.id"],
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index(
        "ix_execution_events_task_timestamp",
        "execution_events",
        ["task_run_id", "timestamp"],
    )
    op.create_index(
        "ix_execution_events_workflow_timestamp",
        "execution_events",
        ["workflow_run_id", "timestamp"],
    )


def downgrade() -> None:
    """Remove the initial workflow schema in dependency order."""

    op.drop_index("ix_execution_events_workflow_timestamp", table_name="execution_events")
    op.drop_index("ix_execution_events_task_timestamp", table_name="execution_events")
    op.drop_table("execution_events")
    op.drop_index("ix_task_runs_workflow", table_name="task_runs")
    op.drop_index("ix_task_runs_status_retry", table_name="task_runs")
    op.drop_index("ix_task_runs_scheduling", table_name="task_runs")
    op.drop_index("ix_task_runs_lease_expiry", table_name="task_runs")
    op.drop_table("task_runs")
    op.drop_index("ix_workflow_runs_tenant_created", table_name="workflow_runs")
    op.drop_index("ix_workflow_runs_status", table_name="workflow_runs")
    op.drop_table("workflow_runs")
    op.drop_index("ix_task_dependencies_parent", table_name="task_dependencies")
    op.drop_index("ix_task_dependencies_child", table_name="task_dependencies")
    op.drop_table("task_dependencies")
    op.drop_table("task_definitions")
    op.drop_table("workflow_definitions")
