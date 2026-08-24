"""Add cancellation, idempotency, and tenant isolation controls.

Revision ID: 20260823_0008
Revises: 20260823_0007
Create Date: 2026-08-23
"""

from collections.abc import Sequence

import sqlalchemy as sa

from alembic import op

revision: str = "20260823_0008"
down_revision: str | None = "20260823_0007"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Persist tenant limits, submission keys, and cancelled attempts."""

    op.drop_constraint("attempt_status", "task_attempts", type_="check")
    op.create_check_constraint(
        "attempt_status",
        "task_attempts",
        "status IN ('RUNNING', 'SUCCEEDED', 'FAILED', 'TIMED_OUT', 'ABANDONED', 'CANCELLED')",
    )
    op.create_table(
        "tenant_quotas",
        sa.Column("tenant_id", sa.Uuid(), nullable=False),
        sa.Column("max_running_tasks", sa.Integer(), nullable=False),
        sa.Column("max_queued_tasks", sa.Integer(), nullable=False),
        sa.Column("last_scheduled_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.CheckConstraint(
            "max_running_tasks > 0",
            name="ck_tenant_quotas_running_positive",
        ),
        sa.CheckConstraint(
            "max_queued_tasks > 0",
            name="ck_tenant_quotas_queued_positive",
        ),
        sa.PrimaryKeyConstraint("tenant_id"),
    )
    op.execute(
        """
        INSERT INTO tenant_quotas (
            tenant_id, max_running_tasks, max_queued_tasks
        )
        SELECT DISTINCT tenant_id, 100, 1000
        FROM workflow_runs
        """
    )
    op.create_table(
        "submission_idempotency",
        sa.Column("tenant_id", sa.Uuid(), nullable=False),
        sa.Column("idempotency_key", sa.String(length=255), nullable=False),
        sa.Column("request_hash", sa.String(length=64), nullable=False),
        sa.Column("workflow_run_id", sa.Uuid(), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.ForeignKeyConstraint(
            ["workflow_run_id"],
            ["workflow_runs.id"],
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("tenant_id", "idempotency_key"),
    )
    op.create_index(
        "ix_submission_idempotency_workflow",
        "submission_idempotency",
        ["workflow_run_id"],
    )


def downgrade() -> None:
    """Remove tenant and submission controls."""

    op.drop_index(
        "ix_submission_idempotency_workflow",
        table_name="submission_idempotency",
    )
    op.drop_table("submission_idempotency")
    op.drop_table("tenant_quotas")
    op.drop_constraint("attempt_status", "task_attempts", type_="check")
    op.create_check_constraint(
        "attempt_status",
        "task_attempts",
        "status IN ('RUNNING', 'SUCCEEDED', 'FAILED', 'TIMED_OUT', 'ABANDONED')",
    )
