"""Add registered workers and task assignment integrity.

Revision ID: 20260823_0004
Revises: 20260823_0003
Create Date: 2026-08-23
"""

from collections.abc import Sequence

import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

from alembic import op

revision: str = "20260823_0004"
down_revision: str | None = "20260823_0003"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

worker_status = sa.Enum(
    "ONLINE",
    "DRAINING",
    "OFFLINE",
    "DEAD",
    name="worker_status",
    native_enum=False,
    create_constraint=True,
    length=32,
)


def upgrade() -> None:
    """Create worker capacity state and connect task assignments."""

    op.create_table(
        "workers",
        sa.Column("id", sa.Uuid(), nullable=False),
        sa.Column("hostname", sa.String(length=255), nullable=False),
        sa.Column("status", worker_status, nullable=False),
        sa.Column(
            "registered_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column(
            "last_heartbeat_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column("capacity", sa.Integer(), nullable=False),
        sa.Column("active_tasks", sa.Integer(), nullable=False),
        sa.Column("completed_tasks", sa.Integer(), nullable=False),
        sa.Column("failed_tasks", sa.Integer(), nullable=False),
        sa.Column("metadata", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.CheckConstraint("active_tasks >= 0", name="ck_workers_active_nonnegative"),
        sa.CheckConstraint("active_tasks <= capacity", name="ck_workers_active_within_capacity"),
        sa.CheckConstraint("capacity > 0", name="ck_workers_capacity_positive"),
        sa.CheckConstraint("completed_tasks >= 0", name="ck_workers_completed_nonnegative"),
        sa.CheckConstraint("failed_tasks >= 0", name="ck_workers_failed_nonnegative"),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index(
        "ix_workers_status_heartbeat",
        "workers",
        ["status", "last_heartbeat_at"],
    )
    op.create_foreign_key(
        "fk_task_runs_assigned_worker",
        "task_runs",
        "workers",
        ["assigned_worker_id"],
        ["id"],
        ondelete="SET NULL",
    )


def downgrade() -> None:
    """Remove worker capacity state and task assignment integrity."""

    op.drop_constraint(
        "fk_task_runs_assigned_worker",
        "task_runs",
        type_="foreignkey",
    )
    op.drop_index("ix_workers_status_heartbeat", table_name="workers")
    op.drop_table("workers")
