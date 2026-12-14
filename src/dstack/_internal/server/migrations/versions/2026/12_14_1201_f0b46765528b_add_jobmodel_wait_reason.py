"""Add JobModel.wait_reason

Revision ID: f0b46765528b
Revises: c7f683c51696
Create Date: 2026-12-14 12:01:00.000000+00:00

"""

import sqlalchemy as sa
from alembic import op

# revision identifiers, used by Alembic.
revision = "f0b46765528b"
down_revision = "c7f683c51696"
branch_labels = None
depends_on = None


def upgrade() -> None:
    with op.batch_alter_table("jobs", schema=None) as batch_op:
        batch_op.add_column(sa.Column("wait_reason", sa.Text(), nullable=True))


def downgrade() -> None:
    with op.batch_alter_table("jobs", schema=None) as batch_op:
        batch_op.drop_column("wait_reason")
