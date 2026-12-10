import asyncio
from unittest.mock import AsyncMock

import httpx
import pytest

from app.brokers.kis import client as client_module
from app.brokers.kis.client import KISClient
from app.core.settings import settings


@pytest.mark.parametrize(('market', 'index_code'), [('KOSPI', '0001'), ('KOSDAQ', '1001')])
def test_index_daily_history_uses_the_official_get_contract_without_scaling_or_pagination(tmp_path, monkeypatch, market, index_code):
    sent = []
    response = {'rt_cd': '0', 'output2': [{'stck_bsop_date': '20261110', 'bstp_nmix_prpr': '2500.25'}]}

    def transport(request):
        sent.append(request)
        return httpx.Response(200, json=response, headers={'tr_cont': 'M'})

    real_client = httpx.AsyncClient
    monkeypatch.setattr(client_module.httpx, 'AsyncClient', lambda *args, **kwargs: real_client(
        *args, transport=httpx.MockTransport(transport), **kwargs,
    ))
    monkeypatch.setattr(settings, 'kis_token_cache_directory', str(tmp_path))
    monkeypatch.setattr(settings, 'kis_app_key', 'test-key')
    monkeypatch.setattr(settings, 'kis_app_secret', 'test-secret')
    client = KISClient(use_mock=False)
    monkeypatch.setattr(client, 'issue_access_token', AsyncMock(return_value={'access_token': 'test-token'}))

    result = asyncio.run(client.fetch_market_index_daily_chart(market=market, start_date='20261013', end_date='20261110'))

    assert result == response
    assert len(sent) == 1
    request = sent[0]
    assert request.method == 'GET'
    assert request.url.path == '/uapi/domestic-stock/v1/quotations/inquire-daily-indexchartprice'
    assert request.headers['tr_id'] == 'FHKUP03500100'
    assert dict(request.url.params) == {
        'FID_COND_MRKT_DIV_CODE': 'U', 'FID_INPUT_ISCD': index_code,
        'FID_INPUT_DATE_1': '20261013', 'FID_INPUT_DATE_2': '20261110', 'FID_PERIOD_DIV_CODE': 'D',
    }


@pytest.mark.parametrize('kind', ['stock', 'index'])
def test_daily_history_deadline_is_checked_after_transport_setup_before_network(tmp_path, monkeypatch, kind):
    real_client, sent = httpx.AsyncClient, []
    expired = False

    def setup(*args, **kwargs):
        nonlocal expired
        expired = True
        return real_client(*args, transport=httpx.MockTransport(lambda request: sent.append(request)), **kwargs)

    def guard():
        if expired:
            raise TimeoutError('target session has opened')

    monkeypatch.setattr(client_module.httpx, 'AsyncClient', setup)
    monkeypatch.setattr(settings, 'kis_token_cache_directory', str(tmp_path))
    monkeypatch.setattr(settings, 'kis_app_key', 'test-key')
    monkeypatch.setattr(settings, 'kis_app_secret', 'test-secret')
    client = KISClient(use_mock=False)
    monkeypatch.setattr(client, 'issue_access_token', AsyncMock(return_value={'access_token': 'test-token'}))
    kwargs = {'start_date': '20261013', 'end_date': '20261110', 'deadline_guard': guard}
    request = client.fetch_domestic_daily_chart('005930', **kwargs) if kind == 'stock' else client.fetch_market_index_daily_chart(market='KOSPI', **kwargs)
    with pytest.raises(TimeoutError, match='target session has opened'):
        asyncio.run(request)
    assert sent == []


def test_unsupported_index_market_never_authenticates(monkeypatch):
    client = KISClient(use_mock=False)
    token = AsyncMock()
    monkeypatch.setattr(client, 'issue_access_token', token)
    with pytest.raises(ValueError, match='market must be KOSPI or KOSDAQ'):
        asyncio.run(client.fetch_market_index_daily_chart(market='KRX', start_date='20261013', end_date='20261110'))
    token.assert_not_awaited()
