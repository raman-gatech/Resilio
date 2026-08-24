"""Add durable attempts and bounded retry policy.

Revision ID: 20260823_0007
Revises: 20260823_0006
Create Date: 2026-08-23
"""

from collections.abc import Sequence

import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

from alembic import op

revision: str = "20260823_0007"
down_revision: str | None = "20260823_0006"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

attempt_status = sa.Enum(
    "RUNNING",
    "SUCCEEDED",
    "FAILED",
    "TIMED_OUT",
    "ABANDONED",
    name="attempt_status",
    native_enum=False,
    create_constraint=True,
    length=32,
)


def upgrade() -> None:
    """Persist attempt history and definition-level retry bounds."""

    op.add_column(
        "task_definitions",
        sa.Column("retry_max_seconds", sa.Integer(), server_default="300", nullable=False),
    )
    op.add_column(
        "task_definitions",
        sa.Column(
            "retry_jitter_ratio",
            sa.Float(),
            server_default="0.2",
            nullable=False,
        ),
    )
    op.create_check_constraint(
        "ck_task_definitions_positive_retry_max",
        "task_definitions",
        "retry_max_seconds > 0",
    )
    op.create_check_constraint(
        "ck_task_definitions_retry_max_gte_base",
        "task_definitions",
        "retry_max_seconds >= retry_base_seconds",
    )
    op.create_check_constraint(
        "ck_task_definitions_retry_jitter_range",
        "task_definitions",
        "retry_jitter_ratio >= 0 AND retry_jitter_ratio <= 1",
    )
    op.create_table(
        "task_attempts",
        sa.Column("id", sa.Uuid(), nullable=False),
        sa.Column("task_run_id", sa.Uuid(), nullable=False),
        sa.Column("attempt_number", sa.Integer(), nullable=False),
        sa.Column("worker_id", sa.Uuid(), nullable=True),
        sa.Column("lease_token", sa.Uuid(), nullable=True),
        sa.Column("status", attempt_status, nullable=False),
        sa.Column("started_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("completed_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("retryable", sa.Boolean(), nullable=True),
        sa.Column("output", postgresql.JSONB(astext_type=sa.Text()), nullable=True),
        sa.Column("error", postgresql.JSONB(astext_type=sa.Text()), nullable=True),
        sa.CheckConstraint("attempt_number > 0", name="ck_task_attempts_number_positive"),
        sa.ForeignKeyConstraint(["task_run_id"], ["task_runs.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["worker_id"], ["workers.id"], ondelete="SET NULL"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint(
            "task_run_id",
            "attempt_number",
            name="uq_task_attempts_run_number",
        ),
    )
    op.create_index(
        "ix_task_attempts_task_started",
        "task_attempts",
        ["task_run_id", "started_at"],
    )
    op.execute(
        """
        INSERT INTO task_attempts (
            id, task_run_id, attempt_number, worker_id, lease_token, status, started_at
        )
        SELECT
            gen_random_uuid(), id, attempt_count, assigned_worker_id, lease_token,
            'RUNNING', COALESCE(started_at, created_at)
        FROM task_runs
        WHERE status = 'RUNNING' AND attempt_count > 0
        """
    )


def downgrade() -> None:
    """Remove attempt history and bounded retry policy."""

    op.drop_index("ix_task_attempts_task_started", table_name="task_attempts")
    op.drop_table("task_attempts")
    op.drop_constraint(
        "ck_task_definitions_retry_jitter_range",
        "task_definitions",
        type_="check",
    )
    op.drop_constraint(
        "ck_task_definitions_retry_max_gte_base",
        "task_definitions",
        type_="check",
    )
    op.drop_constraint(
        "ck_task_definitions_positive_retry_max",
        "task_definitions",
        type_="check",
    )
    op.drop_column("task_definitions", "retry_jitter_ratio")
    op.drop_column("task_definitions", "retry_max_seconds")
