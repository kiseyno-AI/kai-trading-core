import sqlite3
from datetime import date, timedelta

from app.analytics.agent_comparison import entry_window, mark_window, sessions_for
from app.analytics.agent_comparison_inputs import Signal
from app.analytics.agent_comparison_replay import replay
from app.quotes.research_tape import _SCHEMA

DAY = date(2026, 12, 24)


def test_frozen_quotes_are_paired_in_receipt_order_across_a_holiday(tmp_path):
    dates = sessions_for(DAY, 3)
    start = entry_window(DAY)[0]
    rows = [Signal('short-term-decider', '005930', DAY, start - timedelta(minutes=10), .5, 1, 1, 1, 1)]
    writers = []
    try:
        for day in dates:
            db = sqlite3.connect(tmp_path / f'krx-{day}.sqlite3')
            writers.append(db)
            db.execute('PRAGMA journal_mode=WAL')
            db.execute('PRAGMA user_version=1')
            db.executescript(_SCHEMA)
            def book(at, lag, bid, ask, source='H0STASP0', halted=None, db=db):
                db.execute('''INSERT INTO observations
                    (symbol,observed_at,received_at,bid,ask,bid_size,ask_size,source,halted)
                    VALUES ('005930',?,?,?,?,1000,1000,?,?)''',
                    (at.isoformat(), (at+timedelta(seconds=lag)).isoformat(), bid, ask, source, halted))
            if day == DAY:
                book(start, 0, 6000, 6010, 'rest')
                book(start, 0, 6100, 6110, 'H0STCNT0', 1)
                book(start, 0, 6010, 6000)
                book(start, 4, 6200, 6210)
                book(start, 1, 6012, 6013)
                book(start, 3, 8500, 8510)
                book(start, 2, 7000, 7010, 'H0STCNT0', 0)
            book(mark_window(day)[0], 1, 8000, 8010, 'rest_book')
            db.commit()
        as_of = mark_window(dates[-1])[1] + timedelta(minutes=11)
        result = replay(rows, tmp_path, as_of)
        short = result['comparisons']['short-term-decider/3']
        assert short['completed_cohorts'] == 1
        assert short['fills'][0]['entry_price'] == 7010
        assert short['fills'][0]['exit_price'] == 8000
        assert short['arms']['N']['return_pct'] < (8000 / 7010 - 1) * 100
        assert result['coverage']['short-term-decider']['entries'] == 1
        early = replay(rows, tmp_path, start + timedelta(seconds=1))
        assert early['coverage']['short-term-decider']['entries'] == 0
        assert early['comparisons']['short-term-decider/3']['arms']['N']['return_pct'] is None
    finally:
        for db in writers:
            db.close()


def test_missing_tape_is_not_an_execution_or_flat_return(tmp_path):
    start = entry_window(DAY)[0]
    rows = [Signal('signal-decider', '005930', DAY, start - timedelta(minutes=10), .5, 1, 1, 1, 1)]
    result = replay(rows, tmp_path, start + timedelta(days=135))
    assert result['coverage']['signal-decider']['entries'] == 0
    assert len(result['comparisons']) == 4
    assert result['comparisons']['signal-decider/60']['arms']['N']['return_pct'] is None
    assert not list(tmp_path.iterdir())
