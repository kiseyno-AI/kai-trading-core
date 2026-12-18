"""Keep confirmed KIS calendar days across Core restarts."""
from alembic import op
import sqlalchemy as sa


revision = '20261219_0094'
down_revision = '20261218_0093'
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        'krx_calendar_days',
        sa.Column('calendar_date', sa.Date(), primary_key=True),
        sa.Column('is_open', sa.Boolean(), nullable=False),
        sa.Column('source', sa.String(32), nullable=False),
        sa.Column('fetched_at', sa.DateTime(timezone=True), nullable=False),
        sa.CheckConstraint("source = 'kis_chk_holiday'", name='ck_krx_calendar_days_source'),
    )


def downgrade() -> None:
    op.drop_table('krx_calendar_days')
