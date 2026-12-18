from datetime import date, datetime, timedelta, timezone

import pytest
from sqlalchemy import event
from sqlalchemy.orm import sessionmaker

from app import db
from app.db_models import CurrentQuoteCache, DailyPriceBar, Symbol
from app.quotes import display_prices as prices
from app.quotes.cache import QuoteCache


DAY = date(2026, 12, 18)
CODES = tuple(f'{n:06}' for n in range(1, 101))


def display(symbol, day=DAY, live=None):
    return prices.build_display_price_fields(symbol, market_date=day, realtime_fields=live)


@pytest.fixture
def queries(monkeypatch):
    monkeypatch.setattr(prices, 'quote_cache', QuoteCache())
    with db.isolated_engine.connect() as connection:
        for table in ('symbols', 'current_quote_cache', 'daily_price_bars'):
            connection.exec_driver_sql(f'CREATE TEMP TABLE {table} AS SELECT * FROM {table} WITH NO DATA')
        monkeypatch.setattr(db, 'SessionLocal', sessionmaker(bind=connection))
        connection.execute(Symbol.__table__.insert(), [
            dict(id=i, symbol=s, name_ko=s, market='KRX') for i, s in enumerate(CODES)
        ])
        stamp = datetime(2026, 12, 18, tzinfo=timezone.utc)
        connection.execute(CurrentQuoteCache.__table__.insert(), [
            dict(id=i, symbol_id=i, captured_at=stamp, updated_at=stamp,
                 payload=dict(price=5000 + i, trade_date=(DAY + timedelta(days=i)).isoformat()))
            for i in range(2)
        ])
        connection.execute(DailyPriceBar.__table__.insert(), [
            dict(id=i * 10 + offset, symbol_id=i, trade_date=DAY - timedelta(days=offset),
                 open_price=100, high_price=200, low_price=50, close_price=100 + i,
                 volume=1000, turnover=100000, captured_at=stamp)
            for i, offset in enumerate((0, 1, 3, 4, -1))
        ])
        connection.commit()
        statements = []

        @event.listens_for(connection, 'before_cursor_execute')
        def record(_connection, _cursor, sql, *_):
            if sql.lstrip().upper().startswith('SELECT'):
                statements.append(sql)

        yield statements


def test_hundred_fallbacks_match_single_reads_in_two_selects(queries):
    expected = [display(symbol) for symbol in CODES]
    assert expected[0]['current_price'] == 5000
    assert expected[1]['price_source'] == 'daily_close'
    assert expected[2]['price_status'] == 'stale'
    assert not expected[3]['display_price_available']
    assert not expected[4]['display_price_available']
    queries.clear()
    with prices.display_price_batch(CODES, market_date=DAY):
        assert [display(s) for s in CODES] == expected
        assert display(CODES[-1]) == expected[-1]
    assert len(queries) == 2


def test_live_and_memory_prices_do_not_touch_the_database(queries):
    prices.quote_cache.set(CODES[0], dict(price=123, trade_date=DAY.isoformat()))
    with prices.display_price_batch(CODES, market_date=DAY):
        assert display(CODES[0], live={'current_price': 321})['current_price'] == 321
        assert display(CODES[0])['current_price'] == 123
        assert display(CODES[0])['display_price_fallback_reason'] == 'in_memory_quote_cache'
        assert not queries
        prices.quote_cache.set(CODES[0], dict(price='NaN', trade_date=DAY.isoformat()))
        assert display(CODES[0])['current_price'] == 5000
        assert len(queries) == 1


def test_market_date_symbol_membership_and_builder_exit_isolate_reads(queries):
    tomorrow = DAY + timedelta(days=1)
    with prices.display_price_batch(CODES[:2], market_date=DAY):
        assert display(CODES[1])['current_price'] == 101
        assert len(queries) == 2
        assert display(CODES[1], tomorrow)['current_price'] == 5001
        assert display(CODES[2])['current_price'] == 102
        assert len(queries) == 6
        with pytest.raises(RuntimeError, match='stop'):
            with prices.display_price_batch(CODES, market_date=tomorrow):
                assert display(CODES[1], tomorrow)['current_price'] == 5001
                raise RuntimeError('stop')
        assert display(CODES[1])['current_price'] == 101
        assert len(queries) == 7
    assert display(CODES[1])['current_price'] == 101
    assert len(queries) == 10


def test_failed_batch_uses_next_source_once_and_retries_on_next_build(queries, monkeypatch):
    calls = []

    def unavailable(**kwargs):
        calls.append(kwargs)
        raise TimeoutError('quote lookup timeout')

    with monkeypatch.context() as scoped:
        scoped.setattr(prices, 'load_current_quotes', unavailable)
        with prices.display_price_batch(['000-001', '000002', '000001', None], market_date=DAY):
            assert display(CODES[0])['current_price'] == 100
            assert display(CODES[1])['current_price'] == 101
            assert len(queries) == 1
            assert calls == [dict(symbols=list(CODES[:2]), limit=2)]
    with prices.display_price_batch(CODES, market_date=DAY):
        assert display(CODES[0])['current_price'] == 5000
        assert len(queries) == 2
