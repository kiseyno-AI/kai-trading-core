import json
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
        Book('005930', AT, AT, 10000, 10010, 4, 7, source='H0STASP0'),
        Book('005930', AT, later, 10000, 10010, 4, 7),
    ]


def rest_event(kind, **changes):
    return {
        'kind': kind,
        'price': str(QUOTE[kind]),
        'size': QUOTE[f'{kind}_size'],
        'price_as_of': AT.isoformat(),
        'price_received_at': AT.isoformat(),
        'source': 'kis_orderbook_rest_confirmed',
    } | changes


def write_ledger(ledger, day, uid, events, symbol='005930'):
    folder = ledger / day
    folder.mkdir(parents=True, exist_ok=True)
    row = {'market_date': day, 'symbol': symbol, 'events': events}
    (folder / f'{uid}.json').write_text(json.dumps(row))


def test_same_response_can_span_pending_and_open_ledgers_and_is_counted_once(tmp_path):
    from app.analytics.wait_quote_tape import Book, books

    later = AT + timedelta(seconds=1)
    record(tmp_path, {'source': 'rest'}, {'received_at': later})
    ledger = tmp_path / 'paper-ledger'
    write_ledger(ledger, DAY, 1, [rest_event('ask')])
    write_ledger(ledger, DAY, 2, [rest_event('ask')])
    write_ledger(ledger, '2026-12-23', 3, [{'updates': {'channel_events': {'bid': rest_event('bid')}}}])
    assert [b.received for b in books(tmp_path, DAY, {'005930'}, as_of=later)] == [later]
    assert list(books(tmp_path, DAY, {'005930'}, ledger=ledger, as_of=later)) == [
        Book('005930', AT, AT, 10000, 10010, 4, 7, source='ledger_rest_book'),
        Book('005930', AT, later, 10000, 10010, 4, 7),
    ]


def test_confirmed_rest_tape_is_opt_in_and_supersedes_its_ledger_copy(tmp_path):
    from app.analytics.wait_quote_tape import books

    path = record(tmp_path, {}, {}, {'halted': True}, {'received_at': AT + timedelta(seconds=4)}, {'source': 'rest'})
    # Historical producer versions cannot emit rest_book. Exercise the same v1 schema.
    with sqlite3.connect(path) as db:
        db.execute("UPDATE observations SET source='rest_book', halted=NULLIF(halted,0) WHERE source='H0STCNT0'")
    ledger = tmp_path / 'paper-ledger'
    write_ledger(ledger, DAY, 1, [rest_event('ask'), rest_event('bid')])
    cutoff = AT + timedelta(seconds=4)
    assert not list(books(tmp_path, DAY, {'005930'}, as_of=cutoff))
    result = list(books(tmp_path, DAY, {'005930'}, as_of=cutoff, ledger=ledger, with_pressure=True))
    assert [(b.source, b.pressure) for b in result] == [('rest_book', None)]


def test_matching_ws_and_ledger_book_keeps_ws_evidence(tmp_path):
    from app.analytics.wait_quote_tape import books

    record(tmp_path, {})
    ledger = tmp_path / 'paper-ledger'
    write_ledger(ledger, DAY, 1, [rest_event('ask'), rest_event('bid')])
    assert [b.source for b in books(tmp_path, DAY, {'005930'}, as_of=AT, ledger=ledger)] == ['H0STCNT0']


def test_ledger_never_infers_pair_across_symbols_sources_stamps_or_conflicting_copies(tmp_path):
    from app.analytics.wait_quote_tape import books

    ledger = tmp_path / 'paper-ledger'
    earlier = (AT - timedelta(microseconds=1)).isoformat()
    write_ledger(ledger, DAY, 1, [
        rest_event('ask'), rest_event('bid', source='rest'), rest_event('bid', size=True),
        rest_event('bid', price_as_of=earlier), rest_event('bid', price_received_at=earlier),
    ])
    write_ledger(ledger, DAY, 2, [rest_event('bid')], symbol='000660')
    symbols = {'005930', '000660'}
    assert not list(books(tmp_path, DAY, symbols, as_of=AT, ledger=ledger))
    write_ledger(ledger, DAY, 3, [rest_event('bid'), rest_event('bid', price='9990')])
    assert not list(books(tmp_path, DAY, symbols, as_of=AT, ledger=ledger))


def test_ledger_only_quotes_obey_the_same_cutoff_age_and_session(tmp_path):
    from app.analytics.wait_quote_tape import books

    ledger = tmp_path / 'paper-ledger'
    cutoff = AT + timedelta(seconds=3)
    auction = AT.replace(hour=6, minute=20, second=0)
    events = [
        rest_event(kind, price_as_of=at.isoformat(), price_received_at=seen.isoformat())
        for at, seen in [
            (AT, cutoff), (AT, cutoff + timedelta(microseconds=1)), (auction, auction),
            (AT, AT - timedelta(microseconds=1)),
        ]
        for kind in ('ask', 'bid')
    ]
    write_ledger(ledger, DAY, 1, events)
    assert not list(books(tmp_path, DAY, {'005930'}, as_of=AT, ledger=ledger))
    assert [b.received for b in books(tmp_path, DAY, {'005930'}, as_of=auction, ledger=ledger)] == [cutoff]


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


def test_rest_pair_order_across_equivalent_offsets_and_nonconsecutive_duplicates(tmp_path, caplog):
    from app.analytics.wait_quote_tape import books

    later = AT + timedelta(seconds=1)
    record(tmp_path, {'received_at': later}, {'received_at': later, 'observed_at': later})
    ledger = tmp_path / 'paper-ledger'
    write_ledger(ledger, DAY, 1, [
        rest_event('ask', price_received_at=AT.strftime('%Y-%m-%dT09:00:01+09:00')),
        rest_event('bid', price_received_at=AT.isoformat().replace('+00:00', 'Z')),
        rest_event('ask', price_received_at=later.isoformat()),
        rest_event('bid', price_received_at=later.isoformat()),
    ])
    (ledger / DAY / '2.json').write_text(DAY + ' kis_orderbook_rest_confirmed broken')
    (ledger / DAY / '3.json').symlink_to(ledger / DAY / '2.json')
    path = list(books(tmp_path, DAY, {'005930'}, as_of=later, ledger=ledger))
    assert [b.source for b in path] == ['ledger_rest_book', 'H0STCNT0', 'H0STCNT0']
    assert [b.received for b in path] == [AT, later, later]
    assert 'skipped 1' in caplog.text


@pytest.mark.parametrize('interruption', [{'halted': True}, {'bid_size': 0}, {'bid': 10010}])
def test_intervening_invalid_tape_book_breaks_support_even_if_neither_price_is_tradable(tmp_path, interruption):
    from app.analytics.short_breakout import replay
    from app.analytics.wait_quote_tape import books

    later = AT + timedelta(seconds=1)
    last = AT + timedelta(seconds=2)
    record(tmp_path, {}, dict(interruption, observed_at=later, received_at=later),
           {'observed_at': last, 'received_at': last})
    path = list(books(tmp_path, DAY, {'005930'}, ledger=tmp_path / 'ledger', as_of=last))
    row = {'symbol': '005930', 'source_snapshot_id': 1, 'decision_agent_name': 'short-term-decider',
           'holding_horizon_sessions': 3, 'buy_direction': 'at_or_above', 'trigger_price': 10000,
           'chase_limit_price': 10100, 'target_price': 12000, 'stop_loss_price': 9700}
    assert len(path) == 2
    assert not replay([row], path, confirmations=1)
    assert replay([row], path, confirmations=0)[1].quantity == 7


def test_breakout_study_separates_dates_with_only_ledger_evidence(monkeypatch, tmp_path):
    from app.analytics import short_breakout

    ledger = tmp_path / 'ledger'
    write_ledger(ledger, DAY, 1, [rest_event('ask'), rest_event('bid')])
    row = {'symbol': '005930', 'source_snapshot_id': 1, 'decision_agent_name': 'short-term-decider',
           'holding_horizon_sessions': 3, 'buy_direction': 'at_or_above', 'entry_session': DAY,
           'source_day': '2026-12-23'}
    groups = {'short-term-decider': [row]}
    monkeypatch.setattr(short_breakout, 'load_panel', lambda *a: (groups, [DAY], {}, {}, None, []))
    monkeypatch.setattr(short_breakout, '_inputs', lambda *a: ({1: {'close': 10000}}, {}))
    monkeypatch.setattr(short_breakout, 'compare', lambda *a: {'dates': sorted(a[-1])})
    result = short_breakout.study(AT, ledger, tmp_path, 30)
    assert result['ledger_only']['dates'] == [DAY]
    assert result['coverage'][DAY]['additional'] == 1
    assert 'dates' not in result
