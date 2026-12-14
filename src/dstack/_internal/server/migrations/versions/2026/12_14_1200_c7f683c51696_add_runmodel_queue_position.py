"""Add RunModel.queue_position

Revision ID: c7f683c51696
Revises: e4a1c9f2b7d3
Create Date: 2026-12-14 12:00:00.000000+00:00

"""

import sqlalchemy as sa
from alembic import op

# revision identifiers, used by Alembic.
revision = "c7f683c51696"
down_revision = "e4a1c9f2b7d3"
branch_labels = None
depends_on = None


def upgrade() -> None:
    with op.batch_alter_table("runs", schema=None) as batch_op:
        batch_op.add_column(sa.Column("queue_position", sa.Integer(), nullable=True))


def downgrade() -> None:
    with op.batch_alter_table("runs", schema=None) as batch_op:
        batch_op.drop_column("queue_position")
