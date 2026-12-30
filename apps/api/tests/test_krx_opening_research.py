import asyncio
import json
from datetime import datetime, timedelta
from unittest.mock import Mock

import pytest

from app.agent_cli.shadow import digest
from app.core.settings import settings
from app.quotes import kis_realtime_prices as quotes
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


def save(root, data, checksum=None):
    path = root / '2027-01-04-panel.json'
    path.write_text(json.dumps({'digest': checksum or digest(data), 'panel': data}))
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


def test_first_five_minutes_are_tape_only_even_with_no_live_watch(stream, monkeypatch):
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
    now[0] = OPEN + timedelta(minutes=5)
    asyncio.run(service._sync_subscriptions(socket, approval_key='test'))
    assert len(requests(socket)) == 4
    assert {x[0] for x in requests(socket)[2:]} == {settings.kis_realtime_price_unsubscribe_tr_type}
    assert not asyncio.run(service._has_stream_targets())
    assert service.ingest_price_message(trade) == []
    assert not service._prices and not watcher.mock_calls
    assert service._research_tape.offer.call_count == 2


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
    now[0] = OPEN + timedelta(minutes=5)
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
        now[0] = OPEN + timedelta(minutes=5)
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
    now[0] = OPEN + timedelta(minutes=5)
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


def test_empty_live_session_uses_one_socket_and_records_real_tape(stream, monkeypatch, tmp_path):
    import sqlite3
    from contextlib import closing
    from unittest.mock import AsyncMock, MagicMock

    from app.quotes.research_tape import ResearchTape

    service, socket, now = stream
    tape = service._research_tape = ResearchTape(str(tmp_path))
    market = _market_state('OPEN', now=now[0])
    market.session_open_at = OPEN.isoformat()
    connection = MagicMock()
    connection.__aenter__.return_value = socket
    connect = Mock(return_value=connection)
    monkeypatch.setattr(quotes.websockets, 'connect', connect)
    monkeypatch.setattr(quotes, 'async_get_market_state', AsyncMock(return_value=market))
    service.refresh_subscription_source_if_due = AsyncMock(return_value={})
    service.client.issue_approval_key = AsyncMock(return_value={'approval_key': 'test'})

    async def receive():
        if now[0] == OPEN + timedelta(seconds=1):
            now[0] = OPEN + timedelta(seconds=2)
            row = _price_fields(hhmmss='100002', business_date='20270104')
            return _message_for_rows([{**row, 'CNTG_VOL': '5'}])
        now[0] = OPEN + timedelta(minutes=5)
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
    assert not service._prices
    with closing(sqlite3.connect(tmp_path / 'krx-2027-01-04.sqlite3')) as db:
        assert db.execute('SELECT symbol, source, volume FROM observations').fetchall() == [('005930', TRADE, 5)]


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
