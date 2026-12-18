import asyncio
import inspect
import socket
import threading
import time
from datetime import datetime
from unittest.mock import AsyncMock

import httpx
import pytest
import uvicorn

from app.brokers.kis.client import KISClient, KISClientError
from app.core.settings import settings
from app.quotes.names import _extract_company_name
from kis_mock.server import KST, SYMBOLS, create_app

ORDER = '/uapi/domestic-stock/v1/trading/order-cash'
PRICE = '/uapi/domestic-stock/v1/quotations/inquire-price'
BUY = dict(order_side='buy', account_number='12345678', account_product_code='01',
           symbol='005930', order_division_code='00', order_quantity='4', order_price='14300')


@pytest.fixture(scope='module')
def loopback():
    with socket.socket() as sock:
        sock.bind(('127.0.0.1', 0))
        server = uvicorn.Server(uvicorn.Config(create_app(latency=False), log_level='critical',
                                               access_log=False, log_config=None, ws='none'))
        thread = threading.Thread(target=server.run, kwargs={'sockets': [sock]}, daemon=True)
        thread.start()
        try:
            start = time.monotonic()
            while not server.started:
                assert thread.is_alive() and time.monotonic() - start < 5
                time.sleep(0.01)
            yield f'http://127.0.0.1:{sock.getsockname()[1]}'
        finally:
            server.should_exit = True
            thread.join(5)
            assert not thread.is_alive()


@pytest.fixture
def lab(loopback, tmp_path, monkeypatch):
    monkeypatch.setenv('NO_PROXY', '127.0.0.1')
    monkeypatch.setenv('no_proxy', '127.0.0.1')
    for name in ('kis_mock_base_url', 'kis_base_url'):
        monkeypatch.setattr(settings, name, loopback)
    monkeypatch.setattr(settings, 'kis_app_key', 'kis-lab-only')
    monkeypatch.setattr(settings, 'kis_app_secret', 'synthetic')
    monkeypatch.setattr(settings, 'kis_token_cache_directory', str(tmp_path / 'oauth'))
    monkeypatch.setattr(settings, 'upstream_http_logging_enabled', False)
    client = KISClient(use_mock=True)
    # Exercise the real HTTP, auth and decoding paths without consuming a shared broker slot.
    monkeypatch.setattr(client, '_wait_for_request_slot', AsyncMock())
    monkeypatch.setattr(client, '_wait_for_shared_request_slot', AsyncMock())
    with httpx.Client(base_url=loopback, trust_env=False) as controller:
        controller.post('/__lab/reset').raise_for_status()
        yield client, controller


def test_core_public_rest_contracts_and_100_symbol_sweep(lab):
    client, controller = lab
    controller.post('/__lab/scenarios', json={'rules': [{'path': ORDER, 'fill': 'open'}]}).raise_for_status()

    async def run():
        today = datetime.now(KST).strftime('%Y%m%d')
        args = dict(**BUY, market='KOSPI', index_code='0001', exchange='NASDAQ', start_date=today,
                    end_date=today, trade_date=today, base_date=today, market_code='J', sector_code='0001',
                    exchange_forward_order_orgno='00001', replace_cancel_division_code='02',
                    all_quantity_order_yn='Y', period_division='inner', inquiry_start_date=today,
                    inquiry_end_date=today, sell_buy_division_code='00', conclusion_division='00',
                    inquiry_division='00', inquiry_division_3='00')
        assert (await client.issue_approval_key())['approval_key'] == 'kis-lab-approval'
        for name in vars(KISClient):
            if not name.startswith(('fetch_', 'submit_')):
                continue
            if name == 'fetch_domestic_multi_quotes':
                rows = []
                for start in range(0, 100, 30):
                    rows.extend(await client.fetch_domestic_multi_quotes(list(SYMBOLS[start:start + 30])))
                assert len(rows) == len(SYMBOLS)
                continue
            method = getattr(client, name)
            kwargs = {k: args[k] for k, p in inspect.signature(method).parameters.items()
                      if p.default is p.empty}
            if name.startswith('fetch_overseas_') and 'index_code' in kwargs:
                kwargs['index_code'] = 'SPX'
            if name == 'submit_domestic_order_cancel_replace':
                kwargs['order_price'] = '0'
            data = await method(**kwargs)
            assert data, name
            if name == 'submit_domestic_cash_order':
                args['broker_order_id'] = data['output']['ODNO']

    asyncio.run(run())
    counts = controller.get('/__lab/stats').json()['by_path']
    assert counts['/oauth2/tokenP'] == 1
    assert counts[ORDER] == 1
    assert counts['/uapi/domestic-stock/v1/quotations/intstock-multprice'] == 4


@pytest.mark.parametrize('event', [
    {'outcome': 'malformed'}, {'outcome': 'empty'}, {'payload': {'output': {'stck_prpr': '100'}}},
    {'outcome': 'http429'}, {'outcome': 'disconnect'},
])
def test_incomplete_read_cannot_masquerade_as_empty_success(lab, event):
    client, controller = lab
    controller.post('/__lab/scenarios', json={'rules': [{'path': PRICE, **event}]}).raise_for_status()
    with pytest.raises(KISClientError) as failed:
        asyncio.run(client.fetch_domestic_quote('005930'))
    assert failed.value.retryable and not failed.value.ambiguous_submission
    assert asyncio.run(client.fetch_domestic_quote('005930'))['output']['stck_prpr']


@pytest.mark.parametrize('event', [
    {'outcome': 'malformed'}, {'payload': {'rt_cd': '0', 'output': {}}},
    {'payload': {'rt_cd': '0', 'output': {'ODNO': '0000000000'}}},
    {'outcome': 'accepted_disconnect'},
])
def test_order_without_ack_is_ambiguous_and_never_replayed(lab, event):
    client, controller = lab
    controller.post('/__lab/scenarios', json={'rules': [{'path': ORDER, **event}]}).raise_for_status()
    with pytest.raises(KISClientError) as failed:
        asyncio.run(client.submit_domestic_cash_order(**BUY))
    assert failed.value.ambiguous_submission and not failed.value.retryable
    assert controller.get('/__lab/stats').json()['by_path'][ORDER] == 1
    if event.get('outcome') == 'accepted_disconnect':
        balance = asyncio.run(client.fetch_domestic_account_balance(
            account_number='12345678', account_product_code='01'))
        assert balance['output1'][0]['hldg_qty'] == '4'


def test_missing_company_output_falls_through():
    assert _extract_company_name({'output': None}, '005930') is None

def test_reuse_quote_connection_only_for_one_task_and_still_admit_each_read(lab, monkeypatch):
    client, _ = lab
    clients = []
    original = httpx.AsyncClient

    def track(*args, **kwargs):
        connection = original(*args, **kwargs)
        clients.append(connection)
        return connection

    async def run():
        await client.issue_access_token()
        client._wait_for_shared_request_slot.reset_mock()
        monkeypatch.setattr(httpx, 'AsyncClient', track)
        from app.brokers.kis.client import quote_connections
        async with quote_connections(client):
            await client.fetch_market_index_price(index_code='0001')
            await client.fetch_market_index_time_series(index_code='0001')
            await client.fetch_market_index_price(index_code='0001')
            assert len(clients) == 1
            assert client._wait_for_shared_request_slot.await_count == 3
            await asyncio.create_task(client.fetch_domestic_quote('000001'))
            assert len(clients) == 2
            await client.fetch_domestic_account_balance(account_number='12345678', account_product_code='01')
            assert len(clients) == 3
        assert all(c.is_closed for c in clients)
        await client.fetch_domestic_quote('000001')
        assert len(clients) == 4

    asyncio.run(run())


@pytest.mark.parametrize('failures', [1, 2])
def test_balance_ledger_rate_limit_reenters_admission_once(lab, failures):
    client, controller = lab
    path = '/uapi/domestic-stock/v1/trading/inquire-balance'
    controller.post('/__lab/scenarios', json={'rules': [
        {'path': path, 'outcome': 'http500', 'times': failures,
         'payload': {'rt_cd': '1', 'msg_cd': 'EGW00215'}},
    ]}).raise_for_status()
    asyncio.run(client.issue_access_token())
    client._wait_for_shared_request_slot.reset_mock()
    lookup = client.fetch_domestic_account_balance(account_number='12345678', account_product_code='01')
    if failures == 1:
        assert asyncio.run(lookup)['output2']
    else:
        with pytest.raises(KISClientError):
            asyncio.run(lookup)
    assert controller.get('/__lab/stats').json()['by_path'][path] == 2
    assert client._wait_for_shared_request_slot.await_count == 2


@pytest.mark.parametrize('data', [
    {'rt_cd': '0'}, {'rt_cd': '0', 'output1': {}, 'output2': {'dnca_tot_amt': '10'}},
    {'rt_cd': '0', 'output1': [None], 'output2': {}},
])
def test_malformed_balance_is_not_a_flat_account(lab, data):
    client, controller = lab
    controller.post('/__lab/scenarios', json={'rules': [
        {'path': '/uapi/domestic-stock/v1/trading/inquire-balance', 'payload': data},
    ]}).raise_for_status()
    with pytest.raises(KISClientError):
        asyncio.run(client.fetch_domestic_account_balance(account_number='12345678', account_product_code='01'))


def test_real_socket_timeouts_and_incomplete_bodies_on_every_rest_contract(loopback):
    from kis_mock.server import AUTH, method_for, routes

    with httpx.Client(base_url=loopback, trust_env=False) as controller:
        controller.post('/__lab/reset').raise_for_status()
        for path, variants in (dict.fromkeys(AUTH, ('',)) | routes()).items():
            for tr_id in variants:
                controller.post('/__lab/scenarios', json={'rules': [
                    {'path': path, 'tr_id': tr_id, 'outcome': 'disconnect'},
                    {'path': path, 'tr_id': tr_id, 'outcome': 'timeout', 'delay_ms': 250},
                ]}).raise_for_status()
                headers = {'tr_id': tr_id}
                with pytest.raises(httpx.RemoteProtocolError):
                    controller.request(method_for(path), path, headers=headers)
                with pytest.raises(httpx.ReadTimeout):
                    controller.request(method_for(path), path, headers=headers,
                                       timeout=httpx.Timeout(5, read=0.02))
        # An expired call cannot mutate the next test's ledger.
        controller.post('/__lab/reset').raise_for_status()


def test_missing_hash_is_a_pre_submit_failure(lab):
    client, controller = lab
    controller.post('/__lab/scenarios', json={'rules': [
        {'path': '/uapi/hashkey', 'outcome': 'empty'},
    ]}).raise_for_status()
    with pytest.raises(KISClientError) as failed:
        asyncio.run(client.submit_domestic_cash_order(**BUY))
    assert not failed.value.ambiguous_submission
    assert ORDER not in controller.get('/__lab/stats').json()['by_path']


def test_invalid_trade_layout_is_visible_without_publishing_a_price():
    from app.quotes.kis_realtime_prices import KISRealtimePriceService

    service = KISRealtimePriceService()
    for count in ('invalid', '001'):
        assert service.ingest_price_message(f'0|H0STCNT0|{count}|005930^110000^10000') == []
    metrics = service.health_snapshot()['metrics']
    assert metrics['parse_errors'] == metrics['invalid_trade_frames'] == 2
    assert metrics['prices_ingested'] == 0


def test_conflicting_order_evidence_cannot_be_used_as_a_rejection(lab):
    client, controller = lab
    controller.post('/__lab/scenarios', json={'rules': [
        {'path': ORDER, 'payload': {'rt_cd': '1', 'output': {'ODNO': '0000000001'}}},
    ]}).raise_for_status()
    with pytest.raises(KISClientError) as failed:
        asyncio.run(client.submit_domestic_cash_order(**BUY))
    assert failed.value.ambiguous_submission and not failed.value.retryable


def test_service_replay_after_missing_ack_never_submits_twice(lab):
    from decimal import Decimal
    from uuid import uuid4

    from sqlalchemy import delete

    from app.db import engine, session_scope
    from app.db_models import BrokerOrder, BrokerOrderEvent, OrderRequest
    from app.orders.service import TradingOrderPendingSubmissionError, TradingOrderService

    client, controller = lab
    controller.post('/__lab/scenarios', json={'rules': [
        {'path': ORDER, 'payload': {'rt_cd': '0', 'output': {}}},
    ]}).raise_for_status()
    for model in (OrderRequest, BrokerOrder, BrokerOrderEvent):
        model.__table__.create(bind=engine, checkfirst=True)
    service = TradingOrderService(client=client)
    order_id = f'LAB-{uuid4().hex[:12]}'
    args = dict(client_order_id=order_id, account_number='12345678', account_product_code='01',
                symbol='005930', quantity=Decimal('1'), price=Decimal('14300'),
                order_type='limit', time_in_force='day', source='api')
    try:
        with pytest.raises(TradingOrderPendingSubmissionError):
            asyncio.run(service.submit_buy_order(**args))
        result = asyncio.run(service.submit_buy_order(**args))
        assert result['idempotent_replay']
        assert result['order']['current_status'] == 'pending_submit'
        assert controller.get('/__lab/stats').json()['by_path'][ORDER] == 1
    finally:
        with session_scope() as db:
            for model in (BrokerOrderEvent, BrokerOrder, OrderRequest):
                db.execute(delete(model).where(model.client_order_id == order_id))
