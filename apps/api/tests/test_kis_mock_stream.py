"""Local WebSocket wire tests. No provider socket or order persistence."""

from datetime import datetime
from time import monotonic
from unittest.mock import Mock

import pytest
from fastapi import WebSocketDisconnect
from fastapi.testclient import TestClient

from app.orders.kis_realtime_order_notices import KISRealtimeOrderNoticeService
from app.quotes.kis_realtime_prices import KISRealtimePriceService, parse_realtime_price_message
from kis_mock.server import KST, Lab, Rule, create_app


@pytest.fixture
def server():
    app = create_app(latency=False, ws_limit=2)
    app.state.lab.now = lambda: datetime(2026, 12, 18, 10, 12, 14, tzinfo=KST)
    return app


@pytest.fixture
def lab(server):
    return server.state.lab


@pytest.fixture
def ws(server):
    with TestClient(server).websocket_connect('/') as connection:
        yield connection


def request(tr_id='H0STCNT0', symbol='005930', *, action='1', approval=Lab.approval_key):
    return {
        'header': {'approval_key': approval, 'custtype': 'P', 'tr_type': action, 'content-type': 'utf-8'},
        'body': {'input': {'tr_id': tr_id, 'tr_key': symbol}},
    }


def test_price_subscription_consumed_by_core(ws, lab):
    ws.send_json(request())
    reply = ws.receive_json()
    assert reply['header']['tr_key'] == '005930'
    assert reply['body']['msg_cd'] == 'OPSP0000'
    frame = ws.receive_text()
    assert len(frame.split('|')[3].split('^')) == 47
    tick, = parse_realtime_price_message(frame, received_at=lab.now())
    assert (tick.symbol, tick.current_price, tick.bid_price, tick.ask_price) == ('005930', 14300, 14290, 14310)
    assert tick.price_as_of == lab.now()
    assert tick.change == 100 and tick.change_pct > 0
    assert tick.raw_fields['STCK_LWPR'] == '14100'
    assert tick.raw_fields['STCK_HGPR'] == '14500'
    assert lab.paths['WS'] == 1 and not lab.hours


def test_book_injected_ask_is_the_price_core_observes(ws, lab, monkeypatch):
    lab.rules = [Rule(path='WS', tr_id='H0STASP0', symbol='005930', payload={'ASKP1': '14320'})]
    ws.send_json(request('H0STASP0'))
    assert ws.receive_json()['body']['rt_cd'] == '0'
    frame = ws.receive_text()
    assert len(frame.split('|')[3].split('^')) == 63
    service = KISRealtimePriceService()
    service._orderbook_symbols.add('005930')
    observations = Mock()
    monkeypatch.setattr('app.agent_context.wait_price_observations.wait_price_observations', observations)
    service._ingest_orderbook_message(frame, received_at=lab.now())
    assert observations.observe_ask.call_args.args == ('005930', 14320, 100)
    assert observations.observe_bid.call_args.args == ('005930', 14290, 100)


def test_subscription_limit_and_release(ws, lab):
    lab.ws_limit = 1
    ws.send_json(request())
    assert ws.receive_json()['body']['rt_cd'] == '0'
    ws.receive_text()
    ws.send_json(request())
    assert ws.receive_json()['body']['msg_cd'] == 'OPSP0002'
    ws.send_json(request('H0STASP0'))
    assert ws.receive_json()['body']['msg_cd'] == 'OPSP0008'
    ws.send_json(request(action='2'))
    assert ws.receive_json()['body']['msg_cd'] == 'OPSP0001'
    ws.send_json(request('H0STASP0'))
    assert ws.receive_json()['body']['rt_cd'] == '0'
    assert ws.receive_text().startswith('0|H0STASP0|001|')
    assert lab.paths['WS'] == 5


def test_invalid_messages_do_not_take_channels_or_echo_secrets(ws, lab):
    for bad in [request(approval='invalid-key'), request('INVALID'), request(symbol='999999'),
                request(action='3'), {}, None, {'body': {'input': []}}]:
        ws.send_json(bad)
        reply = ws.receive_json()
        assert reply['body']['rt_cd'] != '0' and 'invalid-key' not in str(reply)
    ws.send_text('not json')
    assert ws.receive_json()['body']['rt_cd'] != '0'
    ws.send_bytes(b'invalid')
    assert ws.receive_json()['body']['rt_cd'] != '0'
    assert lab.paths['WS'] == 9


@pytest.mark.parametrize('outcome', ['business', 'unauthorized', 'throttle', 'http500'])
def test_negative_ack_is_delayed_and_retryable(ws, lab, outcome):
    lab.rules = [Rule(path='WS', outcome=outcome, delay_ms=20)]
    start = monotonic()
    ws.send_json(request())
    assert ws.receive_json()['body']['rt_cd'] != '0'
    assert monotonic() - start >= 0.015
    ws.send_json(request())
    assert ws.receive_json()['body']['rt_cd'] == '0'


def test_disconnect(ws, lab):
    lab.rules = [Rule(path='WS', outcome='disconnect')]
    ws.send_json(request())
    with pytest.raises(WebSocketDisconnect) as error:
        ws.receive_text()
    assert error.value.code == 1011


@pytest.mark.parametrize('outcome', ['timeout', 'empty', 'malformed'])
def test_missing_or_invalid_data_is_not_a_trade(ws, lab, outcome):
    lab.rules = [Rule(path='WS', outcome=outcome, delay_ms=5)]
    ws.send_json(request())
    if outcome != 'timeout':
        assert ws.receive_json()['body']['rt_cd'] == '0'
    if outcome == 'malformed':
        assert not parse_realtime_price_message(ws.receive_text())
    ws.send_json(request('H0STASP0'))
    assert ws.receive_json()['header']['tr_id'] == 'H0STASP0'


@pytest.mark.parametrize('tr_id', ['H0STCNI0', 'H0STCNI9'])
def test_notice_requires_explicit_injection_and_core_can_read_it(ws, lab, tr_id):
    ws.send_json(request(tr_id, 'lab-client'))
    assert ws.receive_json()['header']['encrypt'] == 'Y'
    ws.send_json(request(tr_id, 'lab-client', action='2'))
    assert ws.receive_json()['body']['msg_cd'] == 'OPSP0001'
    payload = {'STCK_SHRN_ISCD': '005930', 'CNTG_QTY': '2', 'CNTG_UNPR': '14310', 'ODER_NO': '000001'}
    lab.rules = [Rule(path='WS', tr_id=tr_id, payload=payload)]
    ws.send_json(request(tr_id, 'lab-client'))
    keys = ws.receive_json()['body']['output']
    encrypted, channel, count, text = ws.receive_text().split('|')
    assert (encrypted, channel, count) == ('1', tr_id, '001')
    service = KISRealtimeOrderNoticeService()
    decoded = service._decrypt_notice_payload(cipher_text=text, **keys)
    assert len(decoded.split('^')) == 26
    assert service._deserialize_notice_fields(decoded).items() >= payload.items()


def test_control_route_and_batched_trades(server):
    client = TestClient(server)
    with client.websocket_connect('/tryitout/H0STCNT0') as socket:
        rows = []
        for code in ('005930', '000660'):
            socket.send_json(request(symbol=code))
            assert socket.receive_json()['body']['rt_cd'] == '0'
            rows.append(socket.receive_text().split('|')[3])
    rule = {'path': 'WS', 'tr_id': 'H0STCNT0', 'payload': '0|H0STCNT0|002|' + '^'.join(rows)}
    assert client.post('/__lab/scenarios', json={'rules': [rule]}).status_code == 200
    with client.websocket_connect('/') as socket:
        socket.send_json(request())
        assert socket.receive_json()['body']['rt_cd'] == '0'
        ticks = parse_realtime_price_message(socket.receive_text())
        assert [(tick.symbol, tick.current_price) for tick in ticks] == [('005930', 14300), ('000660', 11600)]
    assert client.get('/__lab/stats').json()['by_path']['WS'] == 3


def test_stream_ticks_and_heartbeat_continue_while_an_ack_is_delayed(server, lab, monkeypatch):
    monkeypatch.setattr('kis_mock.stream._TICK_SECONDS', 0.02)
    monkeypatch.setattr('kis_mock.stream._HEARTBEAT_SECONDS', 0.01)
    lab.rules = [Rule(path='WS', tr_id='H0STASP0', delay_ms=180)]
    with TestClient(server).websocket_connect('/') as socket:
        socket.send_json(request())
        assert socket.receive_json()['body']['rt_cd'] == '0'
        assert socket.receive_text().startswith('0|H0STCNT0|001|')
        socket.send_json(request('H0STASP0'))
        heartbeat = socket.receive_json()
        assert heartbeat['header']['tr_id'] == 'PINGPONG'
        socket.send_json(heartbeat)
        assert socket.receive_text().startswith('0|H0STCNT0|001|')


@pytest.mark.parametrize('tr_id,ask,bid', [('H0STCNT0', 10, 11), ('H0STASP0', 3, 13)])
def test_etf_spread_matches_resting_book(ws, tr_id, ask, bid):
    ws.send_json(request(tr_id, '069500'))
    assert ws.receive_json()['body']['rt_cd'] == '0'
    fields = ws.receive_text().split('|')[3].split('^')
    assert (fields[ask], fields[bid]) == ('10005', '9995')
