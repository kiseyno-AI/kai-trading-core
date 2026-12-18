"""Keep one compact dashboard WAIT view per KRX trading session."""
from alembic import op
import sqlalchemy as sa


revision = '20261218_0093'
down_revision = '20261215_0092'
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        'monitoring_wait_views',
        sa.Column('market_date', sa.Date(), primary_key=True),
        sa.Column('source_market_date', sa.Date(), nullable=False),
        sa.Column('revision', sa.String(64), nullable=False),
        sa.Column('observations', sa.JSON(), nullable=False),
        sa.Column('built_at', sa.DateTime(timezone=True), nullable=False),
    )


def downgrade() -> None:
    op.drop_table('monitoring_wait_views')
