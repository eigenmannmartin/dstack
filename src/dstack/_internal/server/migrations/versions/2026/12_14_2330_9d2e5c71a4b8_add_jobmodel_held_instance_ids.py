"""Add JobModel.held_instance_ids

Revision ID: 9d2e5c71a4b8
Revises: f0b46765528b
Create Date: 2026-12-14 23:30:00.000000+00:00

"""

import sqlalchemy as sa
from alembic import op

# revision identifiers, used by Alembic.
revision = "9d2e5c71a4b8"
down_revision = "f0b46765528b"
branch_labels = None
depends_on = None


def upgrade() -> None:
    with op.batch_alter_table("jobs", schema=None) as batch_op:
        batch_op.add_column(sa.Column("held_instance_ids", sa.Text(), nullable=True))


def downgrade() -> None:
    with op.batch_alter_table("jobs", schema=None) as batch_op:
        batch_op.drop_column("held_instance_ids")
