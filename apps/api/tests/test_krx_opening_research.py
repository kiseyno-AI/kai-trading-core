import asyncio
import json
import sqlite3
from contextlib import closing
from datetime import datetime, timedelta
from unittest.mock import Mock

import pytest

from app.agent_cli.shadow import digest
from app.core.settings import settings
from app.quotes import kis_realtime_prices as quotes
from app.quotes.opening_research import closing_symbols
from app.quotes.research_tape import ResearchTape
from tests.test_kis_realtime_price_service import (
    FakeKISRealtimePriceClient,
    FakeWebSocket,
    _market_state,
    _message_for_rows,
    _price_fields,
)

OPEN = datetime(2027, 1, 4, 10, tzinfo=quotes.KST)
TRADE, BOOK = 'H0STCNT0', 'H0STASP0'


def panel():
    symbols = {
        '005930': [{'basis': 'document', 'correction': False, 'corp_code': '00126380'}],
        '000660': [{'basis': 'title', 'correction': False, 'corp_code': '00164779'}],
        '035420': [{'basis': 'document', 'correction': True, 'corp_code': '00266961'}],
    }
    return {
        'session': '2027-01-04', 'source_day': '2026-12-30', 'status': 'available',
        'cutoff': '2027-01-04T09:48:00+09:00', 'frozen_at': '2027-01-04T09:49:00+09:00',
        'coverage': {'original_documents': 1}, 'sample': list(symbols), 'symbols': symbols,
    }


def save(root, data, checksum=None, *, session='2027-01-04'):
    path = root / f'{session}-panel.json'
    path.write_text(json.dumps({'digest': checksum or digest(data), 'panel': data}))
    path.chmod(0o600)
    return path


def save_watch(root, strategy='short', **overrides):
    data = panel()
    signal = strategy == 'signal'
    if signal:
        data['fundamentals'] = {'005930': {}}
        data['coverage']['signal_candidates'] = 1
    save(root, data)
    row = {
        'symbol': '005930', 'status': 'relative_watch' if signal else 'up_watch',
        'direction': 'outperform' if signal else 'higher', 'evidence_quality': 'observed',
        'horizon_sessions': 20 if signal else 3, 'last_session': '2027-01-29' if signal else '2027-01-06',
        'available_at': '2027-01-04T10:07:01+09:00', 'review_digest': 'a' * 64, 'with_news': False,
    }
    if signal:
        row['benchmark'] = '069500'
    row.update(overrides)
    watch = {
        'session': data['session'], 'advisory_only': True, 'panel_digest': digest(data),
        'completed_at': '2027-01-04T10:08:00+09:00', 'short': [], 'signal': [],
    }
    watch[strategy].append(row)
    path = root / '2027-01-04-watch.json'
    path.write_text(json.dumps({**watch, 'digest': digest(watch)}))
    path.chmod(0o600)
    return path


def requests(socket):
    return [(m['header']['tr_type'], m['body']['input']['tr_id'], m['body']['input']['tr_key']) for m in socket.sent]


@pytest.fixture
def stream(monkeypatch, tmp_path):
    tmp_path.chmod(0o700)
    save(tmp_path, panel())
    now = [OPEN + timedelta(seconds=1)]
    monkeypatch.setattr(quotes, '_utc_now', lambda: now[0])
    monkeypatch.setattr(settings, 'krx_opening_panel_dir', str(tmp_path))
    monkeypatch.setattr(settings, 'kis_realtime_price_subscribe_pause_seconds', 0)
    monkeypatch.setattr(settings, 'kis_realtime_price_max_subscriptions', 3)
    monkeypatch.setattr(settings, 'kis_use_mock', False)
    service = quotes.KISRealtimePriceService(client=FakeKISRealtimePriceClient(), research_tape=Mock(),
                                            session_history=Mock())
    market = _market_state('OPEN', now=now[0])
    market.session_open_at = OPEN.isoformat()
    service._record_market_session(market, active=True)
    return service, FakeWebSocket(), now


def test_opening_and_decision_windows_are_tape_only_even_with_no_live_watch(stream, monkeypatch):
    service, socket, now = stream
    watcher = Mock()
    monkeypatch.setattr('app.agent_context.wait_price_observations.wait_price_observations', watcher)
    assert asyncio.run(service._has_stream_targets())
    asyncio.run(service._sync_subscriptions(socket, approval_key='test'))
    assert set(requests(socket)) == {('1', TRADE, '005930'), ('1', BOOK, '005930')}
    row = _price_fields(hhmmss='100001', business_date='20270104')
    trade = _message_for_rows([row])
    book = ['005930', '100001', '0'] + ['71600'] * 10 + ['71400'] * 10 + ['2'] * 10 + ['3'] * 10 + [''] * 20
    assert service.ingest_price_message(trade) == []
    asyncio.run(service._handle_message(socket, '0|H0STASP0|001|' + '^'.join(book)))
    assert [c.args[0]['source'] for c in service._research_tape.offer.call_args_list] == [TRADE, BOOK]
    assert not service.subscription_snapshot()['subscribed_symbols']
    assert not service.subscription_snapshot()['desired_symbols']
    assert not service._pending_session_history and not service._prices and not service._orderbooks
    assert not watcher.mock_calls
    now[0] = OPEN + timedelta(minutes=14, seconds=59)
    assert asyncio.run(service._has_stream_targets())
    asyncio.run(service._sync_subscriptions(socket, approval_key='test'))
    assert len(socket.sent) == 2
    row = _price_fields(hhmmss='101459', business_date='20270104')
    assert service.ingest_price_message(_message_for_rows([row])) == []
    book[1] = '101459'
    asyncio.run(service._handle_message(socket, '0|H0STASP0|001|' + '^'.join(book)))
    assert [c.args[0]['source'] for c in service._research_tape.offer.call_args_list] == [TRADE, BOOK] * 2
    now[0] = OPEN + timedelta(minutes=15)
    asyncio.run(service._sync_subscriptions(socket, approval_key='test'))
    assert len(requests(socket)) == 4
    assert {x[0] for x in requests(socket)[2:]} == {settings.kis_realtime_price_unsubscribe_tr_type}
    assert not asyncio.run(service._has_stream_targets())
    assert service.ingest_price_message(trade) == []
    assert not service._prices and not watcher.mock_calls
    assert service._research_tape.offer.call_count == 4


def test_new_live_watches_preempt_research_and_wait_for_channel_ack(stream):
    service, socket, now = stream
    assert asyncio.run(service._has_stream_targets())
    service.observe_monitored_symbols(['000660'], trigger='test')
    asyncio.run(service._sync_subscriptions(socket, approval_key='test'))
    assert requests(socket)[0] == ('1', TRADE, '000660')
    assert len(requests(socket)) == 3
    service._apply_runtime_monitored_source(quotes.KISRealtimeMonitoredSymbolSource(
        symbols=('000660', '035420'), market_date='2027-01-04', source_version=now[0],
        membership_complete=True, protected_symbols=('000660',), critical_protected_symbols=('000660',),
    ), trigger='test', expected_observation_revision=None)
    asyncio.run(service._sync_subscriptions(socket, approval_key='test'))
    assert set(requests(socket)[3:]) == {('2', BOOK, '005930'), ('2', TRADE, '005930')}
    for count, channel in enumerate((BOOK, TRADE), 1):
        asyncio.run(service._handle_message(socket, json.dumps({
            'header': {'tr_id': channel, 'tr_key': '005930'},
            'body': {'rt_cd': '0', 'msg_cd': 'OPSP0001'},
        })))
        asyncio.run(service._sync_subscriptions(socket, approval_key='test'))
        assert len(socket.sent) == 5 + count
    assert requests(socket)[5:] == [('1', BOOK, '000660'), ('1', TRADE, '035420')]
    assert service.subscription_snapshot()['subscribed_symbols'] == ['000660', '035420']
    assert not service._opening_channels


def test_signal_benchmark_uses_a_spare_pair_during_a_late_start(stream, tmp_path, monkeypatch):
    service, socket, now = stream
    now[0] = OPEN + timedelta(minutes=7)
    data = panel()
    data['fundamentals'] = {'005930': {}}
    data['coverage']['signal_candidates'] = 1
    save(tmp_path, data)
    monkeypatch.setattr(settings, 'kis_realtime_price_max_subscriptions', 4)
    assert asyncio.run(service._has_stream_targets())
    asyncio.run(service._sync_subscriptions(socket, approval_key='test'))
    assert set(requests(socket)) == {
        ('1', channel, symbol) for channel in (TRADE, BOOK) for symbol in ('005930', '069500')
    }


@pytest.mark.parametrize('shared', [False, True])
def test_halt_invalidates_a_recent_print_without_checkpointing_a_price(stream, shared, tmp_path):
    service, socket, now = stream
    assert asyncio.run(service._has_stream_targets())
    if shared:
        service.observe_monitored_symbols(['005930'], trigger='test')
    asyncio.run(service._sync_subscriptions(socket, approval_key='test'))
    tape = service._research_tape = ResearchTape(str(tmp_path))
    tape.start()
    try:
        row = dict(_price_fields(hhmmss='100001', business_date='20270104'), CNTG_VOL='1')
        service.ingest_price_message(_message_for_rows([row]))
        now[0] += timedelta(seconds=1)
        halt = dict(row, STCK_CNTG_HOUR='100002', STCK_PRPR='', TRHT_YN='Y', BIDP1='', ASKP1='')
        service.ingest_price_message(_message_for_rows([halt]))
    finally:
        tape.stop()
    with closing(sqlite3.connect(tmp_path / 'krx-2027-01-04.sqlite3')) as db:
        assert db.execute('SELECT price, halted FROM observations ORDER BY rowid').fetchall() == [
            (71500, 0), (None, 1),
        ]
        assert db.execute('SELECT close, trade_count FROM minute_bars').fetchall() == [(71500, 1)]
    if shared:
        assert service._pending_session_history[OPEN.date()]['005930'].as_of == OPEN + timedelta(seconds=1)
    else:
        assert not service._pending_session_history and not service._prices


def test_due_signal_on_twentieth_session_shares_live_slots_and_reports_shortfall(
    stream, tmp_path, monkeypatch, caplog,
):
    service, socket, now = stream
    save_watch(tmp_path, strategy='signal')
    now[0] = datetime(2027, 1, 29, 15, 17, 59, tzinfo=quotes.KST)
    market = _market_state('OPEN', now=now[0])
    market.session_open_at = '2027-01-29T09:00:00+09:00'
    market.session_close_at = '2027-01-29T15:30:00+09:00'
    service._record_market_session(market, active=True)
    assert not asyncio.run(service._has_stream_targets())
    now[0] += timedelta(seconds=1)
    assert asyncio.run(service._has_stream_targets())
    assert 'capacity_limited=1' in caplog.text
    monkeypatch.setattr(settings, 'kis_realtime_price_max_subscriptions', 4)
    service.observe_monitored_symbols(['005930'], trigger='test')
    asyncio.run(service._sync_subscriptions(socket, approval_key='test'))
    assert requests(socket)[0] == ('1', TRADE, '005930')
    assert set(requests(socket)[1:]) == {('1', BOOK, '005930'), ('1', BOOK, '069500'), ('1', TRADE, '069500')}
    assert service.subscription_snapshot()['subscribed_symbols'] == ['005930']
    # A warm-up book or a subscription confirmation cannot substitute for a frame at the mark.
    book = ['005930', '151800', '0'] + ['71600'] * 10 + ['71400'] * 10 + ['2'] * 10 + ['3'] * 10 + [''] * 20
    asyncio.run(service._handle_message(socket, '0|H0STASP0|001|' + '^'.join(book)))
    now[0] = now[0].replace(second=59)
    trade = _price_fields(hhmmss='151859', business_date='20270129')
    service.ingest_price_message(_message_for_rows([trade]))
    now[0] += timedelta(seconds=1)
    book[0:2] = ['069500', '151900']
    asyncio.run(service._handle_message(socket, '0|H0STASP0|001|' + '^'.join(book)))
    now[0] += timedelta(seconds=3)
    for _ in range(2):
        assert asyncio.run(service._has_stream_targets())
    assert caplog.text.count('missing_trade_frames=1 missing_book_frames=1') == 1


@pytest.mark.parametrize('condition', [
    'invalid_digest', 'changed_panel', 'missing_watch', 'permissions', 'wrong_close', 'unknown_symbol',
    'wrong_due_date', 'late', 'conflicting_direction', 'receipt_only',
])
def test_exit_requires_a_matched_watch_and_calendar(stream, tmp_path, condition):
    service, socket, now = stream
    path = save_watch(tmp_path, **{
        'unknown_symbol': {'symbol': '000660'},
        'wrong_due_date': {'last_session': '2027-01-05'},
        'late': {'available_at': '2027-01-04T10:08:01+09:00'},
        'conflicting_direction': {'status': 'no_long_view'},
        'receipt_only': {'evidence_quality': 'receipt_only'},
    }.get(condition, {}))
    if condition == 'invalid_digest':
        path.write_text(path.read_text().replace('10:07:01', '10:07:02'))
    if condition == 'changed_panel':
        save(tmp_path, {**panel(), 'news': {}})
    if condition == 'missing_watch':
        path.unlink()
    if condition == 'permissions':
        path.chmod(0o644)
    close = datetime(2027, 1, 6, 15, 30, tzinfo=quotes.KST)
    if condition == 'wrong_close':
        close -= timedelta(hours=1)
    now[0] = close - timedelta(minutes=12)
    market = _market_state('OPEN', now=now[0])
    market.session_open_at = '2027-01-06T09:00:00+09:00'
    market.session_close_at = close.isoformat()
    service._record_market_session(market, active=True)
    assert not asyncio.run(service._has_stream_targets())
    asyncio.run(service._sync_subscriptions(socket, approval_key='test'))
    assert not socket.sent


@pytest.mark.parametrize('lane', ['short', 'signal'])
def test_verified_negative_view_gets_a_tape_exit_without_live_membership(stream, tmp_path, monkeypatch, lane):
    service, socket, now = stream
    signal = lane == 'signal'
    save_watch(tmp_path, lane, status='no_long_view', direction='underperform' if signal else 'lower')
    monkeypatch.setattr(settings, 'kis_realtime_price_max_subscriptions', 4)
    now[0] = datetime(2027, 1, 29 if signal else 6, 15, 18, tzinfo=quotes.KST)
    market = _market_state('OPEN', now=now[0])
    market.session_open_at = now[0].replace(hour=9, minute=0).isoformat()
    market.session_close_at = now[0].replace(minute=30).isoformat()
    service._record_market_session(market, active=True)
    assert asyncio.run(service._has_stream_targets())
    asyncio.run(service._sync_subscriptions(socket, approval_key='test'))
    codes = ['005930', '069500'] if signal else ['005930']
    assert set(requests(socket)) == {('1', channel, code) for channel in (TRADE, BOOK) for code in codes}
    assert not service.subscription_snapshot()['subscribed_symbols']
    assert not service.subscription_snapshot()['desired_symbols']


@pytest.mark.parametrize('lane', ['short', 'signal'])
def test_only_exact_abstentions_in_the_completed_sample_can_use_a_control_slot(stream, tmp_path, lane):
    path = save_watch(tmp_path, lane)
    watch = json.loads(path.read_text())
    del watch['digest']
    if lane == 'signal':
        watch['short'] = [{'symbol': '005930', 'status': 'unverified'}]
    start = datetime(2027, 1, 29 if lane == 'signal' else 6, 9, tzinfo=quotes.KST)
    close = start.replace(hour=15, minute=30)
    row = {'symbol': '005930', 'status': 'abstain'}
    for bad in ({'status': 'unverified'}, {'status': 'observation_only'}, {'symbol': '000660'},
                {'horizon_sessions': 3}, {'evidence_quality': 'receipt_only'}):
        watch[lane] = [{**row, **bad}]
        path.write_text(json.dumps({**watch, 'digest': digest(watch)}))
        assert closing_symbols(tmp_path, start, close) == ()
    watch[lane] = [row]
    path.write_text(json.dumps({**watch, 'digest': digest(watch)}))
    expected = ('005930', '069500') if lane == 'signal' else ('005930',)
    assert closing_symbols(tmp_path, start, close) == expected
    if lane == 'signal':
        data = panel()
        save(tmp_path, data)
        watch['panel_digest'] = digest(data)
        path.write_text(json.dumps({**watch, 'digest': digest(watch)}))
        assert closing_symbols(tmp_path, start, close) == ()


@pytest.mark.parametrize('capacity', [4, 6])
def test_short_control_waits_for_signal_stock_and_benchmark(stream, tmp_path, monkeypatch, capacity):
    service, socket, now = stream
    save_watch(tmp_path, 'signal')
    # On January 29 the January 27 short control competes with the January 4 signal.
    data = {
        **panel(), 'session': '2027-01-27', 'source_day': '2027-01-26',
        'cutoff': '2027-01-27T08:48:00+09:00', 'frozen_at': '2027-01-27T08:49:00+09:00',
        'sample': ['000660'], 'symbols': {'000660': panel()['symbols']['005930']},
    }
    save(tmp_path, data, session=data['session'])
    watch = {
        'session': data['session'], 'advisory_only': True, 'panel_digest': digest(data),
        'completed_at': '2027-01-27T09:08:00+09:00', 'signal': [],
        'short': [{'symbol': '000660', 'status': 'abstain'}],
    }
    path = tmp_path / '2027-01-27-watch.json'
    path.write_text(json.dumps({**watch, 'digest': digest(watch)}))
    path.chmod(0o600)
    now[0] = datetime(2027, 1, 29, 15, 18, tzinfo=quotes.KST)
    market = _market_state('OPEN', now=now[0])
    market.session_open_at = '2027-01-29T09:00:00+09:00'
    market.session_close_at = '2027-01-29T15:30:00+09:00'
    service._record_market_session(market, active=True)
    monkeypatch.setattr(settings, 'kis_realtime_price_max_subscriptions', capacity)
    assert asyncio.run(service._has_stream_targets())
    asyncio.run(service._sync_subscriptions(socket, approval_key='test'))
    assert [code for _, _, code in requests(socket)] == ['005930', '005930', '069500', '069500',
                                                         '000660', '000660'][:capacity]
    assert not service.subscription_snapshot()['subscribed_symbols']


@pytest.mark.parametrize('invalid', [
    {'last_session': '2027-01-05'}, {'horizon_sessions': 20}, {'evidence_quality': 'receipt_only'},
    {'available_at': None}, {'available_at': 'stale'}, {'available_at': '2027-01-04T10:09:00+09:00'},
])
def test_bad_maturity_skips_only_its_row_after_watch_verification(stream, tmp_path, caplog, invalid):
    path = save_watch(tmp_path)
    watch = json.loads(path.read_text())
    del watch['digest']
    data = panel()
    data['symbols']['000660'][0]['basis'] = 'document'
    data['sample'][:2] = sorted(data['sample'][:2], key=lambda code: digest([data['session'], code]))
    data['coverage']['original_documents'] = 2
    save(tmp_path, data)
    watch['panel_digest'] = digest(data)
    watch['short'].insert(0, {**watch['short'][0], 'symbol': '000660', **invalid})
    path.write_text(json.dumps({**watch, 'digest': digest(watch)}))
    start = datetime(2027, 1, 6, 9, tzinfo=quotes.KST)
    close = start.replace(hour=15, minute=30)
    assert closing_symbols(tmp_path, start, close) == ('005930',)
    assert 'lane=short entry=2027-01-04 invalid_rows=1' in caplog.text
    path.write_text(path.read_text().replace('10:07:01', '10:07:02'))
    assert closing_symbols(tmp_path, start, close) == ()


def test_shared_watch_promoted_without_duplicate_registration_and_kept_on_expiry(stream):
    service, socket, now = stream
    assert asyncio.run(service._has_stream_targets())
    asyncio.run(service._sync_subscriptions(socket, approval_key='test'))
    service.observe_monitored_symbols(['005930'], trigger='test')
    asyncio.run(service._sync_subscriptions(socket, approval_key='test'))
    assert len(requests(socket)) == 2
    text = _message_for_rows([_price_fields(hhmmss='100001', business_date='20270104')])
    assert len(service.ingest_price_message(text)) == 1
    assert '005930' in service._pending_session_history[OPEN.date()]
    now[0] = OPEN + timedelta(minutes=15)
    asyncio.run(service._sync_subscriptions(socket, approval_key='test'))
    assert requests(socket)[2:] == [('2', BOOK, '005930')]
    assert service.subscription_snapshot()['subscribed_symbols'] == ['005930']


@pytest.mark.parametrize('condition', [
    'checksum', 'session', 'source_day', 'frozen_at', 'cutoff', 'status', 'sample',
    'coverage', 'permissions', 'missing', 'duplicate_key', 'oversized', 'symlink',
])
def test_bad_or_stale_panel_cannot_register_an_extra_channel(stream, tmp_path, condition):
    service, socket, _ = stream
    data = panel()
    data.update({condition: {
        'session': '2026-12-30', 'source_day': '2026-12-29', 'status': 'clock_unavailable',
        'frozen_at': OPEN.isoformat(), 'cutoff': (OPEN - timedelta(minutes=31)).isoformat(),
        'sample': ['005930'], 'coverage': {'original_documents': 0},
    }.get(condition)})
    path = save(tmp_path, data, 'invalid' if condition == 'checksum' else None)
    if condition == 'permissions':
        path.chmod(0o644)
    if condition == 'missing':
        path.unlink()
    if condition == 'symlink':
        path.symlink_to(path.rename(path.with_suffix('.bak')))
    if condition == 'duplicate_key':
        path.write_text('{"digest":"duplicate",' + path.read_text()[1:])
    if condition == 'oversized':
        path.write_text(path.read_text() + ' ' * (8 << 20))
    assert not asyncio.run(service._has_stream_targets())
    service.observe_monitored_symbols(['000660'], trigger='test')
    asyncio.run(service._sync_subscriptions(socket, approval_key='test'))
    assert requests(socket) == [('1', TRADE, '000660')]


@pytest.mark.parametrize('condition', ['before', 'wrong_opening', 'expired', 'small_cap', 'disabled', 'no_tape'])
def test_no_preopen_or_partial_pair_subscription(stream, monkeypatch, condition):
    service, socket, now = stream
    if condition == 'before':
        now[0] = OPEN - timedelta(seconds=1)
    if condition == 'wrong_opening':
        now[0] = OPEN - timedelta(hours=1)
        service._health['market_session_open_at'] = now[0].isoformat()
    if condition == 'expired':
        now[0] = OPEN + timedelta(minutes=15)
    if condition == 'disabled':
        monkeypatch.setattr(settings, 'krx_opening_panel_dir', '')
    if condition == 'small_cap':
        monkeypatch.setattr(settings, 'kis_realtime_price_max_subscriptions', 1)
    if condition == 'no_tape':
        service._research_tape = None
    assert not asyncio.run(service._has_stream_targets())
    asyncio.run(service._sync_subscriptions(socket, approval_key='test'))
    assert not socket.sent


def test_optional_refusal_does_not_disable_live_books_or_retry(stream):
    service, socket, _ = stream
    assert asyncio.run(service._has_stream_targets())
    service.observe_monitored_symbols(['000660'], trigger='test')
    asyncio.run(service._sync_subscriptions(socket, approval_key='test'))
    asyncio.run(service._handle_message(socket, json.dumps({
        'header': {'tr_id': BOOK, 'tr_key': '005930'},
        'body': {'rt_cd': '1', 'msg1': 'book not available'},
    })))
    asyncio.run(service._sync_subscriptions(socket, approval_key='test'))
    assert requests(socket)[3:] == [('2', TRADE, '005930')]
    service._mark_disconnected()
    service._mark_connected()
    asyncio.run(service._sync_subscriptions(socket, approval_key='test'))
    assert requests(socket)[4:] == [('1', TRADE, '000660')]
    assert not service._orderbook_fallback_market_date


def test_research_unsubscribe_timeout_does_not_disable_live_depth(stream):
    service, socket, now = stream
    assert asyncio.run(service._has_stream_targets())
    service.observe_monitored_symbols(['000660'], trigger='test')
    asyncio.run(service._sync_subscriptions(socket, approval_key='test'))
    now[0] = OPEN + timedelta(minutes=15)
    asyncio.run(service._sync_subscriptions(socket, approval_key='test'))
    service._pending_unsubscriptions[BOOK, '005930'] = 0
    service._pending_unsubscriptions[TRADE, '005930'] = 0
    asyncio.run(service._sync_subscriptions(socket, approval_key='test'))
    assert not service._orderbook_fallback_market_date
    assert not service._pending_unsubscriptions
    assert service.subscription_snapshot()['subscribed_symbols'] == ['000660']
    assert len(socket.sent) == 5
    # Late ACKs can safely release capacity, without forcing a live reconnect.
    asyncio.run(service._handle_message(socket, json.dumps({
        'header': {'tr_id': BOOK, 'tr_key': '005930'},
        'body': {'rt_cd': '0', 'msg_cd': 'OPSP0001'},
    })))
    service.observe_monitored_symbols(['000660', '035420'], trigger='test')
    asyncio.run(service._sync_subscriptions(socket, approval_key='test'))
    assert requests(socket)[5:] == [('1', TRADE, '035420')]


@pytest.mark.parametrize('confirmed', [False, True])
def test_retired_morning_frames_are_ignored_when_exit_window_starts(stream, monkeypatch, confirmed):
    service, socket, now = stream
    watcher = Mock()
    monkeypatch.setattr('app.agent_context.wait_price_observations.wait_price_observations', watcher)
    assert asyncio.run(service._has_stream_targets())
    service.observe_monitored_symbols(['000660'], trigger='test')
    asyncio.run(service._sync_subscriptions(socket, approval_key='test'))
    now[0] = OPEN + timedelta(minutes=15)
    asyncio.run(service._sync_subscriptions(socket, approval_key='test'))
    service._pending_unsubscriptions[TRADE, '005930'] = 0
    asyncio.run(service._sync_subscriptions(socket, approval_key='test'))
    assert (TRADE, '005930') in service._opening_uncertain
    if confirmed:
        for channel in (TRADE, BOOK):
            asyncio.run(service._handle_message(socket, json.dumps({
                'header': {'tr_id': channel, 'tr_key': '005930'},
                'body': {'rt_cd': '0', 'msg_cd': 'OPSP0001'},
            })))
    now[0] = OPEN.replace(hour=15, minute=18)
    market = _market_state('OPEN', now=now[0])
    market.session_open_at = OPEN.isoformat()
    market.session_close_at = '2027-01-04T15:30:00+09:00'
    service._record_market_session(market, active=True)
    assert asyncio.run(service._has_stream_targets())
    late = _message_for_rows([_price_fields(hhmmss='151800', business_date='20270104')])
    assert service.ingest_price_message(late) == []
    book = ['005930', '151800', '0'] + ['71600'] * 10 + ['71400'] * 10 + ['2'] * 10 + ['3'] * 10 + [''] * 20
    asyncio.run(service._handle_message(socket, '0|H0STASP0|001|' + '^'.join(book)))
    assert not service._prices and not service._orderbooks and not watcher.mock_calls
    service._research_tape.offer.assert_not_called()


def test_due_exit_waits_for_late_morning_ack_then_reuses_the_pair(stream, tmp_path, monkeypatch):
    service, socket, now = stream
    monkeypatch.setattr(settings, 'kis_realtime_price_max_subscriptions', 5)
    save_watch(tmp_path)
    save(tmp_path, {
        **panel(), 'session': '2027-01-06', 'source_day': '2027-01-05',
        'cutoff': '2027-01-06T08:48:00+09:00', 'frozen_at': '2027-01-06T08:49:00+09:00',
    }, session='2027-01-06')
    now[0] = datetime(2027, 1, 6, 9, tzinfo=quotes.KST)
    market = _market_state('OPEN', now=now[0])
    market.session_open_at = now[0].isoformat()
    market.session_close_at = '2027-01-06T15:30:00+09:00'
    service._record_market_session(market, active=True)
    assert asyncio.run(service._has_stream_targets())
    service.observe_monitored_symbols(['000660'], trigger='test')
    asyncio.run(service._sync_subscriptions(socket, approval_key='test'))
    now[0] += timedelta(minutes=15)
    asyncio.run(service._sync_subscriptions(socket, approval_key='test'))
    for channel in (TRADE, BOOK):
        service._pending_unsubscriptions[channel, '005930'] = 0
    asyncio.run(service._sync_subscriptions(socket, approval_key='test'))
    now[0] = now[0].replace(hour=15, minute=18)

    async def enter_exit_window():
        assert await service._has_stream_targets()
        await service._opening_task

    asyncio.run(enter_exit_window())
    asyncio.run(service._sync_subscriptions(socket, approval_key='test'))
    assert len(socket.sent) == 5
    for channel in (BOOK, TRADE):
        asyncio.run(service._handle_message(socket, json.dumps({
            'header': {'tr_id': channel, 'tr_key': '005930'},
            'body': {'rt_cd': '0', 'msg_cd': 'OPSP0001'},
        })))
    asyncio.run(service._sync_subscriptions(socket, approval_key='test'))
    assert set(requests(socket)[5:]) == {('1', TRADE, '005930'), ('1', BOOK, '005930')}


def test_budget_for_30_originals_preserves_live_depth_and_broker_notice(stream, monkeypatch, tmp_path):
    service, socket, now = stream
    monkeypatch.setattr(settings, 'kis_realtime_price_max_subscriptions', 99)
    monkeypatch.setattr(settings, 'kis_realtime_order_notice_enabled', True)
    data = panel()
    data['symbols'] = {f'{n:06d}': data['symbols']['005930'] for n in range(1, 32)}
    data['sample'] = sorted(data['symbols'], key=lambda s: digest([data['session'], s]))[:30]
    data['coverage']['original_documents'] = 30
    save(tmp_path, data)
    assert asyncio.run(service._has_stream_targets())
    service._apply_runtime_monitored_source(quotes.KISRealtimeMonitoredSymbolSource(
        symbols=('000660', '035420'), market_date='2027-01-04', source_version=now[0],
        membership_complete=True, protected_symbols=('000660',),
    ), trigger='test', expected_observation_revision=None)
    asyncio.run(service._sync_subscriptions(socket, approval_key='test'))
    assert set(requests(socket)[:3]) == {('1', BOOK, '000660'), ('1', TRADE, '000660'), ('1', TRADE, '035420')}
    assert len(socket.sent) == 39
    assert {symbol for _, _, symbol in requests(socket)[3:]} == set(data['sample'][:18])


@pytest.mark.parametrize('exit_due', [False, True])
def test_empty_live_session_uses_one_socket_and_records_real_tape(stream, monkeypatch, tmp_path, exit_due):
    from unittest.mock import AsyncMock, MagicMock

    service, socket, now = stream
    start = OPEN
    end = OPEN + timedelta(minutes=15)
    if exit_due:
        save_watch(tmp_path)
        start = datetime(2027, 1, 6, 15, 18, tzinfo=quotes.KST)
        end = start + timedelta(minutes=1, seconds=3)
        now[0] = start
    tape = service._research_tape = ResearchTape(str(tmp_path))
    market = _market_state('OPEN', now=now[0])
    market.session_open_at = (start.replace(hour=9, minute=0) if exit_due else OPEN).isoformat()
    market.session_close_at = start.replace(hour=15, minute=30).isoformat()
    connection = MagicMock()
    connection.__aenter__.return_value = socket
    connect = Mock(return_value=connection)
    monkeypatch.setattr(quotes.websockets, 'connect', connect)
    monkeypatch.setattr(quotes, 'async_get_market_state', AsyncMock(return_value=market))
    service.refresh_subscription_source_if_due = AsyncMock(return_value={})
    service.client.issue_approval_key = AsyncMock(return_value={'approval_key': 'test'})

    mark = start + timedelta(minutes=1 if exit_due else 8)

    async def receive():
        if now[0] < mark:
            now[0] = mark
            row = _price_fields(hhmmss=now[0].strftime('%H%M%S'), business_date=now[0].strftime('%Y%m%d'))
            return _message_for_rows([{**row, 'CNTG_VOL': '5'}])
        if now[0] == mark:
            now[0] += timedelta(seconds=1)
            book = ['005930', now[0].strftime('%H%M%S'), '0'] + ['71600'] * 10 + ['71400'] * 10
            return '0|H0STASP0|001|' + '^'.join(book + ['2'] * 10 + ['3'] * 10 + [''] * 20)
        now[0] = end
        service._stop_requested = True
        return None

    socket.recv = receive
    tape.start()
    try:
        asyncio.run(asyncio.wait_for(service._run(), timeout=5))
    finally:
        tape.stop()
    assert connect.call_count == service.client.issue_approval_key.await_count == 1
    assert len(socket.sent) == 4
    assert not service._prices and not service._orderbooks
    with closing(sqlite3.connect(tmp_path / f'krx-{start.date()}.sqlite3')) as db:
        assert db.execute("""
            SELECT symbol, source, volume, bid, ask, bid_size, ask_size FROM observations ORDER BY rowid
        """).fetchall() == [
            ('005930', TRADE, 5, 71400, 71600, None, None),
            ('005930', BOOK, None, 71400, 71600, 3, 2),
        ]


@pytest.mark.parametrize('code', ['OPSP0002', 'OPSP0003'])
def test_uncertain_registration_keeps_live_quotes_until_a_live_watch_needs_the_slot(stream, code):
    service, socket, _ = stream
    assert asyncio.run(service._has_stream_targets())
    service.observe_monitored_symbols(['000660'], trigger='test')
    asyncio.run(service._sync_subscriptions(socket, approval_key='test'))
    asyncio.run(service._handle_message(socket, json.dumps({
        'header': {'tr_id': BOOK, 'tr_key': '005930'},
        'body': {'rt_cd': '1', 'msg_cd': code},
    })))
    asyncio.run(service._sync_subscriptions(socket, approval_key='test'))
    assert set(requests(socket)[3:]) == {('2', BOOK, '005930'), ('2', TRADE, '005930')}
    assert service.subscription_snapshot()['subscribed_symbols'] == ['000660']
    # Even a rejected cleanup may still leave the broker's slot occupied.
    asyncio.run(service._handle_message(socket, json.dumps({
        'header': {'tr_id': BOOK, 'tr_key': '005930'},
        'body': {'rt_cd': '1', 'msg_cd': code},
    })))
    service.observe_monitored_symbols(['000660', '035420', '005930'], trigger='test')
    with pytest.raises(quotes.KISRealtimePriceSubscriptionError):
        asyncio.run(service._sync_subscriptions(socket, approval_key='test'))
    service._mark_disconnected()
    service._mark_connected()
    asyncio.run(service._sync_subscriptions(socket, approval_key='test'))
    assert service.subscription_snapshot()['subscribed_symbols'] == ['000660', '005930', '035420']
    assert not service._orderbook_fallback_market_date


def test_cancelled_optional_reader_does_not_cancel_the_connection_loop(stream):
    service, _, _ = stream

    async def check():
        service._opening_at = OPEN
        service._opening_task = asyncio.create_task(asyncio.sleep(5))
        service._opening_task.cancel()
        assert not await service._has_stream_targets()
        service.observe_monitored_symbols(['000660'], trigger='test')
        assert await service._has_stream_targets()

    asyncio.run(check())
