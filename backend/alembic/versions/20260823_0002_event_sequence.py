"""Add deterministic per-workflow event ordering.

Revision ID: 20260823_0002
Revises: 20260823_0001
Create Date: 2026-08-23
"""

from collections.abc import Sequence

import sqlalchemy as sa

from alembic import op

revision: str = "20260823_0002"
down_revision: str | None = "20260823_0001"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Backfill and enforce a stable event sequence within each workflow."""

    op.add_column("execution_events", sa.Column("sequence", sa.Integer(), nullable=True))
    op.execute(
        """
        WITH ranked AS (
            SELECT id,
                   row_number() OVER (
                       PARTITION BY workflow_run_id
                       ORDER BY timestamp, id
                   ) - 1 AS event_sequence
            FROM execution_events
        )
        UPDATE execution_events AS event
        SET sequence = ranked.event_sequence
        FROM ranked
        WHERE event.id = ranked.id
        """
    )
    op.alter_column("execution_events", "sequence", nullable=False)
    op.create_unique_constraint(
        "uq_execution_events_workflow_sequence",
        "execution_events",
        ["workflow_run_id", "sequence"],
    )


def downgrade() -> None:
    """Remove deterministic event sequence metadata."""

    op.drop_constraint(
        "uq_execution_events_workflow_sequence",
        "execution_events",
        type_="unique",
    )
    op.drop_column("execution_events", "sequence")
