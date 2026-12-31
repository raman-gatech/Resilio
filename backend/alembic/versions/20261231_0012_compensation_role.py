"""Separate compensation from ordinary dynamic work using recorded creation events.

Revision ID: 20261231_0012
Revises: 20260823_0011
"""

from collections.abc import Sequence

import sqlalchemy as sa

from alembic import op

revision: str = "20261231_0012"
down_revision: str | None = "20260823_0011"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    # Never infer execution privileges from a task-key suffix. Stop application
    # writers during this migration. Unknown legacy dynamic rows need review.
    connection = op.get_bind()
    ambiguous = connection.scalar(
        sa.text("""
        WITH roles AS (
            SELECT tr.id, tr.dynamic_handler,
                EXISTS (SELECT 1 FROM execution_events e
                    WHERE e.task_run_id = tr.id AND e.workflow_run_id = tr.workflow_run_id
                    AND e.event_type = 'SAGA_COMPENSATION_READY') AS compensation,
                EXISTS (SELECT 1 FROM execution_events e
                    WHERE e.task_run_id = tr.id AND e.workflow_run_id = tr.workflow_run_id
                    AND e.event_type = 'TASK_READY'
                    AND e.metadata->>'reason' = 'dynamic_fan_out') AS fanout
            FROM task_runs tr
        )
        SELECT count(*) FROM roles WHERE
            (dynamic_handler IS NOT NULL AND compensation = fanout)
            OR (dynamic_handler IS NULL AND (compensation OR fanout))
    """)
    )
    if ambiguous:
        raise RuntimeError(
            f"Review {ambiguous} ambiguous legacy dynamic task rows and their creation events "
            "before upgrading; compensation roles cannot be inferred safely."
        )
    op.add_column(
        "task_runs",
        sa.Column("is_compensation", sa.Boolean(), nullable=False, server_default=sa.text("false")),
    )
    connection.execute(
        sa.text("""
        UPDATE task_runs tr SET is_compensation = true WHERE EXISTS (
            SELECT 1 FROM execution_events e
            WHERE e.task_run_id = tr.id AND e.workflow_run_id = tr.workflow_run_id
            AND e.event_type = 'SAGA_COMPENSATION_READY'
        )
    """)
    )
    op.create_check_constraint(
        "ck_task_runs_compensation_handler",
        "task_runs",
        "NOT is_compensation OR dynamic_handler IS NOT NULL",
    )


def downgrade() -> None:
    op.drop_constraint("ck_task_runs_compensation_handler", "task_runs", type_="check")
    op.drop_column("task_runs", "is_compensation")
