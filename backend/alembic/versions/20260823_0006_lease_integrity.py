"""Enforce complete task-lease identity.

Revision ID: 20260823_0006
Revises: 20260823_0005
Create Date: 2026-08-23
"""

from collections.abc import Sequence

from alembic import op

revision: str = "20260823_0006"
down_revision: str | None = "20260823_0005"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Require lease tokens and expiry timestamps to appear together."""

    op.create_check_constraint(
        "ck_task_runs_lease_pair",
        "task_runs",
        "(lease_token IS NULL) = (lease_expires_at IS NULL)",
    )


def downgrade() -> None:
    """Remove the task-lease pair constraint."""

    op.drop_constraint("ck_task_runs_lease_pair", "task_runs", type_="check")
