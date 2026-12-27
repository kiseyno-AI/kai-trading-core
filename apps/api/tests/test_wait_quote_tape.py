import sqlite3
from datetime import UTC, datetime, timedelta

import pytest

from app.quotes.research_tape import ResearchTape

DAY = '2026-12-24'
AT = datetime(2026, 12, 24, 0, 0, 1, tzinfo=UTC)
QUOTE = {
    'source': 'H0STCNT0',
    'symbol': '005930',
    'observed_at': AT,
    'received_at': AT,
    'bid': 10000,
    'ask': 10010,
    'bid_size': 4,
    'ask_size': 7,
    'halted': False,
}


def record(root, *events):
    tape = ResearchTape(str(root))
    tape.start()
    for event in events:
        tape.offer(QUOTE | event)
    tape.stop()
    assert tape.stats()['written'] == len(events)
    return root / f'krx-{DAY}.sqlite3'


def test_tape_replays_paired_books_in_receipt_order_with_a_strict_cutoff(tmp_path):
    from app.analytics.wait_quote_tape import Book, books

    later = AT + timedelta(seconds=1)
    record(
        tmp_path,
        {'received_at': later},
        {'symbol': '000660'},
        {'ask': 10030},
        {'source': 'H0STASP0'},
        {'received_at': later + timedelta(microseconds=1)},
    )
    assert list(books(tmp_path, DAY, {'005930'}, as_of=later)) == [
        Book('005930', AT, AT, 10000, 10030, 4, 7),
        Book('005930', AT, AT, 10000, 10010, 4, 7),
        Book('005930', AT, later, 10000, 10010, 4, 7),
    ]


def test_only_fresh_strictly_uncrossed_continuous_session_quotes_survive(tmp_path):
    from app.analytics.wait_quote_tape import books

    opening = AT.replace(second=0)
    auction = AT.replace(hour=6, minute=20, second=0)
    record(
        tmp_path,
        {'source': 'rest'},
        {'halted': True},
        {'ask': 10000},
        {'bid_size': 0},
        {'ask_size': None},
        {'observed_at': opening - timedelta(microseconds=1)},
        {'observed_at': opening, 'ask': 10020},
        {'received_at': AT - timedelta(microseconds=1)},
        {'received_at': AT + timedelta(seconds=3), 'ask': 10030},
        {'received_at': AT + timedelta(seconds=3, microseconds=1)},
        {'observed_at': auction, 'received_at': auction},
        {'observed_at': auction - timedelta(seconds=1), 'received_at': auction},
    )
    assert [r.ask for r in books(tmp_path, DAY, {'005930'}, as_of=auction)] == [10020, 10030]


def test_closed_tape_does_not_gain_sidecars_and_committed_wal_remains_visible(tmp_path):
    from app.analytics.wait_quote_tape import books

    path = record(tmp_path, {})
    assert len(list(books(tmp_path, DAY, {'005930'}, as_of=AT))) == 1
    assert list(tmp_path.iterdir()) == [path]
    db = sqlite3.connect(path)
    try:
        db.execute('PRAGMA journal_mode=WAL')
        db.execute('UPDATE observations SET ask_size=15')
        db.commit()
        db.execute('UPDATE observations SET ask_size=19')
        assert [r.ask_size for r in books(tmp_path, DAY, {'005930'}, as_of=AT)] == [15]
    finally:
        db.close()


def test_missing_tape_is_empty_and_dates_and_cutoffs_are_checked(tmp_path):
    from app.analytics.wait_quote_tape import books

    assert not list(books(tmp_path, DAY, {'005930'}, as_of=AT))
    assert not list(tmp_path.iterdir())
    with pytest.raises(ValueError):
        list(books(tmp_path, '../' + DAY, {'005930'}, as_of=AT))
    with pytest.raises(ValueError):
        list(books(tmp_path, DAY, {'005930'}, as_of=AT.replace(tzinfo=None)))
    (tmp_path / f'krx-{DAY}.sqlite3').symlink_to(tmp_path / 'other')
    with pytest.raises(ValueError):
        list(books(tmp_path, DAY, {'005930'}, as_of=AT))


def test_pressure_uses_completed_seconds_and_coherent_trading_counters(tmp_path):
    from app.analytics.wait_quote_tape import books

    def sample(sec, buys, sells, cash, *, extra=0):
        t = AT + timedelta(seconds=sec)
        return {
            'observed_at': t,
            'received_at': t,
            'buy_volume': buys,
            'sell_volume': sells,
            'cumulative_volume': buys + sells + extra,
            'turnover': cash,
            'price': 10010,
            'volume': 1,
        }

    record(
        tmp_path,
        sample(0, 10, 10, 200000),
        sample(60, 15, 15, 300000),
        sample(120, 45, 20, 650000),
        sample(121, 45, 150, 1950000),
        sample(121, 45, 160, 2050000),
        sample(122, 50, 165, 2150000, extra=5),
        sample(123, 51, 165, 2160000),
    )
    path = list(books(tmp_path, DAY, {'005930'}, as_of=AT + timedelta(seconds=123), with_pressure=True))
    assert [b.pressure for b in path] == [None, None, None, True, True, False, None]
