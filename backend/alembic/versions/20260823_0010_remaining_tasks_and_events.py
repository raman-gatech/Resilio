"""Add workflow remaining_tasks counter and event streaming index.

Revision ID: 20260823_0010
Revises: 20260823_0009
"""

from collections.abc import Sequence

import sqlalchemy as sa

from alembic import op

revision: str = "20260823_0010"
down_revision: str | None = "20260823_0009"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column(
        "workflow_runs",
        sa.Column(
            "remaining_tasks",
            sa.Integer(),
            nullable=False,
            server_default="0",
        ),
    )
    op.execute(
        """
        UPDATE workflow_runs AS wr
        SET remaining_tasks = (
            SELECT COUNT(*)
            FROM task_runs AS tr
            WHERE tr.workflow_run_id = wr.id
              AND tr.status <> 'SUCCEEDED'
        )
        """
    )
    op.alter_column("workflow_runs", "remaining_tasks", server_default=None)
    op.create_check_constraint(
        "ck_workflow_runs_remaining_tasks_nonnegative",
        "workflow_runs",
        "remaining_tasks >= 0",
    )
    op.create_index(
        "ix_execution_events_stream",
        "execution_events",
        ["timestamp", "workflow_run_id", "sequence"],
    )


def downgrade() -> None:
    op.drop_index("ix_execution_events_stream", table_name="execution_events")
    op.drop_constraint(
        "ck_workflow_runs_remaining_tasks_nonnegative",
        "workflow_runs",
        type_="check",
    )
    op.drop_column("workflow_runs", "remaining_tasks")
