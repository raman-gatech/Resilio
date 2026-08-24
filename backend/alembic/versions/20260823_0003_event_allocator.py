"""Add the transactional workflow event-sequence allocator.

Revision ID: 20260823_0003
Revises: 20260823_0002
Create Date: 2026-08-23
"""

from collections.abc import Sequence

import sqlalchemy as sa

from alembic import op

revision: str = "20260823_0003"
down_revision: str | None = "20260823_0002"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Backfill the next event sequence for every existing workflow run."""

    op.add_column(
        "workflow_runs",
        sa.Column("next_event_sequence", sa.Integer(), nullable=True),
    )
    op.execute(
        """
        UPDATE workflow_runs AS run
        SET next_event_sequence = COALESCE(
            (
                SELECT max(event.sequence) + 1
                FROM execution_events AS event
                WHERE event.workflow_run_id = run.id
            ),
            0
        )
        """
    )
    op.alter_column("workflow_runs", "next_event_sequence", nullable=False)


def downgrade() -> None:
    """Remove the event allocator."""

    op.drop_column("workflow_runs", "next_event_sequence")
