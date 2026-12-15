"""Guard direct daily price writes without scanning or restating historical data."""

from alembic import op
import sqlalchemy as sa


revision = '20261215_0092'
down_revision = '20261124_0091'
branch_labels = None
depends_on = None


def upgrade() -> None:
    if op.get_bind().dialect.name != 'postgresql':
        return
    op.execute(sa.text('''
        CREATE OR REPLACE FUNCTION guard_daily_price_bar() RETURNS trigger
        LANGUAGE plpgsql
        SET search_path FROM CURRENT
        AS $guard$
        BEGIN
            -- A metadata-only refresh must not restate old prices. Changing
            -- price lineage is a new admission, except for FK ON DELETE SET NULL.
            IF TG_OP = 'INSERT' OR NEW.source IS DISTINCT FROM OLD.source OR
                (NEW.eod_run_id IS DISTINCT FROM OLD.eod_run_id AND
                    -- Only the FK cascade sees the parent already removed.
                    (NEW.eod_run_id IS NOT NULL OR EXISTS (
                        SELECT 1 FROM eod_collection_runs WHERE id = OLD.eod_run_id
                    ))) OR
                (NEW.symbol_id, NEW.trade_date, NEW.open_price, NEW.high_price,
                 NEW.low_price, NEW.close_price, NEW.volume, NEW.turnover)
                IS DISTINCT FROM
                (OLD.symbol_id, OLD.trade_date, OLD.open_price, OLD.high_price,
                 OLD.low_price, OLD.close_price, OLD.volume, OLD.turnover)
            THEN
                IF NOT (
                    NEW.close_price > 0 AND NEW.volume >= 0 AND NEW.turnover >= 0
                    AND (NEW.volume > 0 OR NEW.turnover = 0)
                    AND (
                        (NEW.low_price > 0 AND NEW.open_price BETWEEN NEW.low_price AND NEW.high_price
                            AND NEW.close_price BETWEEN NEW.low_price AND NEW.high_price)
                        OR (NEW.open_price = 0 AND NEW.high_price = 0 AND NEW.low_price = 0 AND NEW.volume = 0)
                    )
                ) THEN
                    RAISE EXCEPTION 'Invalid daily OHLCV' USING ERRCODE = '23514';
                END IF;
            END IF;
            IF lower(btrim(NEW.source)) = 'pykrx' AND NEW.eod_run_id IS NOT NULL AND EXISTS (
                SELECT 1 FROM eod_collection_runs
                WHERE id = NEW.eod_run_id AND lower(btrim(trigger)) = 'manual_naver_recovery'
            ) THEN
                RAISE EXCEPTION 'Manual Naver recovery cannot claim PyKRX provenance' USING ERRCODE = '23514';
            END IF;
            RETURN NEW;
        END;
        $guard$
    '''))
    op.execute(sa.text('DROP TRIGGER IF EXISTS trg_daily_price_bar_guard ON daily_price_bars'))
    op.execute(sa.text('''
        CREATE TRIGGER trg_daily_price_bar_guard
        BEFORE INSERT OR UPDATE OF symbol_id, trade_date, open_price, high_price,
            low_price, close_price, volume, turnover, source, eod_run_id ON daily_price_bars
        FOR EACH ROW EXECUTE FUNCTION guard_daily_price_bar()
    '''))


def downgrade() -> None:
    if op.get_bind().dialect.name == 'postgresql':
        op.execute(sa.text('DROP TRIGGER trg_daily_price_bar_guard ON daily_price_bars'))
        op.execute(sa.text('DROP FUNCTION guard_daily_price_bar()'))
