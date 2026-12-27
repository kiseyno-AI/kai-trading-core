from contextlib import closing
from datetime import UTC, datetime, timedelta
from decimal import Decimal
import json
import shutil
import sqlite3
from threading import Event
from time import monotonic, sleep
from unittest.mock import Mock

from app.quotes.research_tape import ResearchTape

AT = datetime(2026, 12, 18, 0, 0, 1, tzinfo=UTC)


def trade(**changes):
    return dict({
        'source': 'H0STCNT0', 'symbol': '005930', 'observed_at': AT, 'received_at': AT,
        'price': Decimal('10000'), 'volume': '2', 'cumulative_volume': '101',
        'strength': '107.24', 'halted': False,
    }, **changes)


def test_session_tape_separates_quotes_from_trades_and_builds_restart_safe_minutes(tmp_path):
    tape = ResearchTape(str(tmp_path))
    tape.start()
    tape.offer(trade(price='10050', volume='3', cumulative_volume=104))
    tape.offer(trade())
    tape.offer(trade(source='rest', observed_at=None, price='9888'))
    tape.offer(trade(source='H0STASP0', ask=10100, bid=10050, depth=[['10100', '10050', '0', '']]))
    tape.stop()

    replay = ResearchTape(str(tmp_path))
    replay.start()
    replay.offer(trade())
    replay.stop()
    assert replay.stats()['duplicates'] == 1
    with closing(sqlite3.connect(tmp_path / 'krx-2026-12-18.sqlite3')) as db:
        assert db.execute('SELECT COUNT(*) FROM observations').fetchone() == (4,)
        assert db.execute("SELECT ask, bid, depth FROM observations WHERE source = 'H0STASP0'").fetchone() == (
            10100, 10050, '[[10100,10050,0,null]]'
        )
        assert db.execute("""
            SELECT symbol, minute_kst, open, high, low, close, volume, vwap, trade_count FROM minute_bars
        """).fetchall() == [('005930', '2026-12-18T09:00:00+09:00', 10000, 10050, 10000, 10050, 5, 10030, 2)]


def test_invalid_timestamps_are_skipped_and_trades_never_invented(tmp_path):
    tape = ResearchTape(str(tmp_path))
    tape.start()
    for event in (
        trade(source='other'), trade(symbol='123'), trade(observed_at=AT.replace(tzinfo=None)),
        trade(observed_at=AT + timedelta(seconds=4)), trade(observed_at=AT - timedelta(seconds=31)),
        trade(source='rest_book', bid=10, ask=11, observed_at=None),
        trade(source='rest_book', bid=10, ask=11, observed_at=AT - timedelta(seconds=31)),
        trade(critical='ignore', observed_at=AT - timedelta(hours=9, seconds=2),
              received_at=AT - timedelta(hours=9)),
        trade(price=Decimal('NaN')), trade(price='garbage'), trade(received_at=None),
    ):
        tape.offer(event)
    tape.offer(trade(halted=True))
    tape.offer(trade(volume=0))
    tape.offer(trade(cumulative_volume=None))
    tape.offer(trade(cumulative_volume='1', volume='2'))
    tape.offer(trade(
        source='H0STASP0', bid='1', ask=2, bid_size='1.5', ask_size=float('inf'),
        depth=[['2', '1', '', 0], ['X', None, 3, 4]], auction_price='5', account='secret',
    ))
    tape.offer(trade(source='rest', account='secret'))
    tape.stop()
    assert tape.stats()['invalid'] == 11
    with closing(sqlite3.connect(tmp_path / 'krx-2026-12-18.sqlite3')) as db:
        assert db.execute('SELECT count(*) FROM minute_bars').fetchone() == (0,)
        assert db.execute("""
            SELECT price, observed_at, volume FROM observations WHERE source = 'rest'
        """).fetchone() == (10000, None, None)
        assert db.execute("""
            SELECT bid_size, ask_size, auction_price, depth FROM observations WHERE source = 'H0STASP0'
        """).fetchone() == (None, None, 5, '[[2,1,null,0],[null,null,3,4]]')
        assert 'secret' not in str(db.execute('SELECT * FROM observations').fetchall())


def test_rest_quotes_survive_without_prints_and_never_borrow_other_sizes(tmp_path):
    from app.quotes import kis_realtime_prices as prices

    tape = ResearchTape(str(tmp_path))
    service = prices.KISRealtimePriceService(research_tape=tape)
    row = {
        'inter_shrn_iscd': '005930', 'inter2_bidp': '99', 'inter2_askp': '100',
        'seln_rsqn': '3', 'shnu_rsqn': '4', 'total_askp_rsqn': '999', 'total_bidp_rsqn': '999',
    }
    tape.start()
    try:
        service._record_wait_ask_samples(['005930'], [
            row, dict(row, shnu_rsqn=''), dict(row, seln_rsqn='0'),
            dict(row, inter2_bidp='101', inter2_prpr='100'), dict(row, inter_shrn_iscd='999999'),
        ], AT)
    finally:
        tape.stop()
    assert not service._prices and not service._orderbooks
    with closing(sqlite3.connect(tmp_path / 'krx-2026-12-18.sqlite3')) as db:
        assert db.execute("""
            SELECT price, bid, ask, bid_size, ask_size, observed_at
            FROM observations ORDER BY rowid
        """).fetchall() == [
            (None, 99, 100, 4, 3, None), (None, 99, 100, None, 3, None),
            (None, 99, 100, 4, None, None), (100, None, None, None, None, None),
        ]


def test_minute_session_and_symbol_boundaries(tmp_path):
    tape = ResearchTape(str(tmp_path))
    tape.start()
    tape.start()
    tape.offer(trade())
    tape.offer(trade(cumulative_volume=110, price=11000))
    tape.offer(trade(symbol='0123A0'))
    for at in (AT + timedelta(minutes=1), AT + timedelta(days=3)):
        tape.offer(trade(received_at=at, observed_at=at, cumulative_volume=112, price='9010'))
    tape.stop()
    tape.stop()
    assert tape.stats()['written'] == 5
    with closing(sqlite3.connect(tmp_path / 'krx-2026-12-18.sqlite3')) as db:
        assert db.execute("""
            SELECT symbol, open, close, volume, volume_gap FROM minute_bars ORDER BY symbol, minute_kst
        """).fetchall() == [
            ('005930', 10000, 11000, 4, 7), ('005930', 9010, 9010, 2, 0), ('0123A0', 10000, 10000, 2, 0),
        ]
    with closing(sqlite3.connect(tmp_path / 'krx-2026-12-21.sqlite3')) as db:
        assert db.execute('SELECT symbol, volume FROM minute_bars').fetchall() == [('005930', 2)]


def test_writer_recovers_after_directory_becomes_available(tmp_path):
    directory = tmp_path / 'not-mounted'
    tape = ResearchTape(str(directory))
    tape.start()
    tape.offer(trade())
    until = monotonic() + 3
    while tape.stats()['write_errors'] == 0 and monotonic() < until:
        sleep(.01)
    assert tape.stats()['dropped'] == 1
    assert not directory.exists()
    directory.mkdir()
    tape.offer(trade())
    tape.stop()
    assert tape.stats()['written'] == 1


def test_full_queue_and_low_disk_do_not_wait_or_create_files(tmp_path, monkeypatch, caplog):
    blocked, proceed = Event(), Event()
    usage = shutil.disk_usage(tmp_path)._replace(free=0)

    def slow_disk_usage(_path):
        blocked.set()
        proceed.wait(timeout=6)
        return usage

    monkeypatch.setattr(shutil, 'disk_usage', slow_disk_usage)
    tape = ResearchTape(str(tmp_path), capacity=1)
    tape.start()
    tape.offer(trade())
    try:
        assert blocked.wait(timeout=2)
        tape.offer(trade())
        tape.offer(trade())
        assert tape.stats()['queued'] == 1
        assert tape.stats()['dropped'] == 1
        tape.stop()
        assert 'queued=1' in caplog.text
    finally:
        proceed.set()
        tape.stop()
    assert tape.stats()['dropped'] == 3
    assert not list(tmp_path.iterdir())
    json.dumps(tape.stats())


def test_confirmed_zero_buy_flow_is_distinct_from_unreported_flow(tmp_path):
    tape = ResearchTape(str(tmp_path))
    tape.start()
    tape.offer(trade(buy_volume='0', sell_volume='101', strength='0.00'))
    tape.offer(trade(symbol='000660', buy_volume='', sell_volume=None, strength=None))
    tape.stop()
    with closing(sqlite3.connect(tmp_path / 'krx-2026-12-18.sqlite3')) as db:
        assert db.execute("""
            SELECT symbol, buy_volume, sell_volume, strength FROM observations ORDER BY symbol
        """).fetchall() == [('000660', None, None, None), ('005930', 0, 101, 0.0)]


def test_missing_optional_packet_fields_preserve_trade_delivery(monkeypatch):
    from app.agent_context.wait_price_observations import wait_price_observations
    from app.quotes import kis_realtime_prices as prices

    tape = Mock()
    tape.stats.return_value = {}
    service = prices.KISRealtimePriceService(research_tape=tape)
    service._health.update(
        market_session_active=True, market_session_open_at='2026-12-18T09:00:00+09:00',
        market_session_close_at='2026-12-18T15:30:00+09:00',
    )
    service._subscribed_symbols.add('005930')
    tick = prices.parse_realtime_price_fields({
        'MKSC_SHRN_ISCD': '005930', 'STCK_PRPR': '10000',
        'BSOP_DATE': '20261218', 'STCK_CNTG_HOUR': '090001',
    }, received_at=AT)
    assert tick is not None
    tick.raw_fields.pop('CNTG_VOL')
    tick.raw_fields.pop('BIDP_RSQN1')
    monkeypatch.setattr(prices, 'parse_realtime_price_message', lambda *a, **kw: [tick])
    observer = Mock()
    monkeypatch.setattr(wait_price_observations, 'observe', observer)

    assert service.ingest_price_message('packet', received_at=AT)[0]['current_price'] == 10000
    observer.assert_called_once_with(tick)
    event = tape.offer.call_args.args[0]
    assert event['volume'] is None and event['bid_size'] is None
    assert service.health_snapshot()['research_excluded_trades'] == 0
