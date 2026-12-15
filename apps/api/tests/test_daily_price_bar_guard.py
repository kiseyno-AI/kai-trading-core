"""Exercise the database boundary independently of the daily collector."""

from pathlib import Path
import runpy
from uuid import uuid4

from alembic.migration import MigrationContext
from alembic.operations import Operations
import pytest
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.schema import CreateSchema

from app.db import engine


def test_price_bar_guard_preserves_history_and_rejects_impossible_sql_writes():
    if engine.dialect.name != 'postgresql':
        pytest.skip('PostgreSQL trigger')
    migration = runpy.run_path(str(
        Path(__file__).resolve().parents[1] / 'db_migrations/versions/20261215_0092_daily_price_bar_guard.py'
    ))
    with engine.connect() as conn, Operations.context(MigrationContext.configure(conn)):
        schema = 'price_guard_' + uuid4().hex
        conn.execute(CreateSchema(schema))
        conn.execute(text(f'SET LOCAL search_path TO "{schema}"'))
        conn.execute(text('CREATE TABLE eod_collection_runs (id int PRIMARY KEY, trigger text)'))
        conn.execute(text(
            "INSERT INTO eod_collection_runs VALUES "
            "(1, 'manual_naver_recovery'), (2, 'daily'), (3, ' MANUAL_NAVER_RECOVERY ')"
        ))
        conn.execute(text('''
            CREATE TABLE daily_price_bars (
                id int PRIMARY KEY, open_price bigint, high_price bigint, low_price bigint,
                close_price bigint, volume bigint, turnover bigint, source text,
                eod_run_id int REFERENCES eod_collection_runs(id) ON DELETE SET NULL,
                per numeric, symbol_id int, trade_date date
            )
        '''))
        rotated = "INSERT INTO daily_price_bars VALUES (1, 106, 96, 101, 98, 250, 24500, 'pykrx', 2)"
        conn.execute(text(rotated))
        migration['upgrade']()
        migration['upgrade']()  # Reapplying the guard is safe.
        conn.execute(text('UPDATE daily_price_bars SET per = 1.1 WHERE id = 1'))
        assert conn.execute(text('SELECT close_price FROM daily_price_bars')).scalar_one() == 98
        conn.execute(text('''
            INSERT INTO daily_price_bars VALUES
            (2, 98, 106, 96, 101, 250, 0, 'pykrx', 2),
            (3, 0, 0, 0, 100, 0, 0, 'pykrx', 2),
            (4, 100, 100, 100, 100, 0, 0, 'naver', 1)
        '''))
        for sql in (
            """INSERT INTO daily_price_bars VALUES
                (5, 100, 100, 100, 100, 1, 100, 'pykrx', 2),
                (6, 106, 96, 101, 98, 250, 24500, 'pykrx', 2)""",
            "UPDATE daily_price_bars SET trade_date = '2026-12-14' WHERE id = 1",
            'UPDATE daily_price_bars SET symbol_id = 3 WHERE id = 1',
            "UPDATE daily_price_bars SET source = 'naver' WHERE id = 1",
            'UPDATE daily_price_bars SET eod_run_id = 3 WHERE id = 1',
            'UPDATE daily_price_bars SET eod_run_id = NULL WHERE id = 1',
            'UPDATE daily_price_bars SET eod_run_id = 3 WHERE id = 2',
            'UPDATE daily_price_bars SET close_price = 107 WHERE id = 2',
            'UPDATE daily_price_bars SET open_price = 95 WHERE id = 2',
            'UPDATE daily_price_bars SET close_price = 0 WHERE id = 3',
            'UPDATE daily_price_bars SET low_price = 100, close_price = 0 WHERE id = 3',
            'UPDATE daily_price_bars SET volume = 1 WHERE id = 3',
            "UPDATE daily_price_bars SET source = 'pykrx' WHERE id = 4",
            "INSERT INTO daily_price_bars VALUES (5, 100, 100, 100, 100, 1, 100, 'pykrx', 1)",
        ):
            with pytest.raises(IntegrityError) as error, conn.begin_nested():
                conn.execute(text(sql))
            assert error.value.orig.sqlstate == '23514'
        assert conn.execute(text('SELECT count(*) FROM daily_price_bars')).scalar_one() == 4
        conn.execute(text('DELETE FROM eod_collection_runs WHERE id = 2'))
        assert tuple(conn.execute(text(
            'SELECT eod_run_id, close_price FROM daily_price_bars WHERE id = 1'
        )).one()) == (None, 98)
        conn.execute(text('''
            UPDATE daily_price_bars SET open_price=98, high_price=106, low_price=96,
                close_price=101, turnover=25000 WHERE id=1
        '''))
        migration['downgrade']()
        conn.execute(text('UPDATE daily_price_bars SET close_price=0 WHERE id=3'))
        migration['upgrade']()
        with pytest.raises(IntegrityError), conn.begin_nested():
            conn.execute(text('UPDATE daily_price_bars SET high_price=90 WHERE id=2'))
