"""Remember which collection linked an article to each symbol."""
from alembic import op
import sqlalchemy as sa


revision = '20261228_0096'
down_revision = '20261226_0095'
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column('external_news_item_symbols', sa.Column('source', sa.String(64), nullable=True))


def downgrade() -> None:
    op.drop_column('external_news_item_symbols', 'source')
