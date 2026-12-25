"""Preserve unpaired KRX volume on insert-only repairs without an EOD run."""
from alembic import op
import sqlalchemy as sa


revision = '20261226_0095'
down_revision = '20261219_0094'
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column('daily_price_bars', sa.Column('repair_unpaired_volume', sa.BigInteger(), nullable=True))


def downgrade() -> None:
    op.drop_column('daily_price_bars', 'repair_unpaired_volume')
