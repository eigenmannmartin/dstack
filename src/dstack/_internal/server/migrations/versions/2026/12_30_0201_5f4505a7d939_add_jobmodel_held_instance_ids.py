"""Add JobModel.held_instance_ids

Revision ID: 5f4505a7d939
Revises: def95c448be8
Create Date: 2026-12-30 02:01:00.000000+00:00

"""

import sqlalchemy as sa
from alembic import op

# revision identifiers, used by Alembic.
revision = "5f4505a7d939"
down_revision = "def95c448be8"
branch_labels = None
depends_on = None


def upgrade() -> None:
    with op.batch_alter_table("jobs", schema=None) as batch_op:
        batch_op.add_column(sa.Column("held_instance_ids", sa.Text(), nullable=True))


def downgrade() -> None:
    with op.batch_alter_table("jobs", schema=None) as batch_op:
        batch_op.drop_column("held_instance_ids")
