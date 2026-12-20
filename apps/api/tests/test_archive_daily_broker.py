"""KIS market evidence uses a cached token and a stubbed HTTP transport."""
import json
from datetime import date, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import httpx
import pytest

from app.brokers.kis.client import KISClient, settings
from app.krx_archive import daily_broker

DAY = date(2025, 12, 18)


@pytest.fixture
def market(monkeypatch):
    monkeypatch.setattr(settings, 'kis_use_mock', False)
    monkeypatch.setattr(settings, 'kis_base_url', 'https://openapi.koreainvestment.com:9443')
    monkeypatch.setattr(settings, 'kis_app_key', 'stub-app-key')
    monkeypatch.setattr(settings, 'kis_app_secret', 'stub-app-secret')
    token = Mock(return_value=SimpleNamespace(access_token='stub-cache'))
    slot = AsyncMock()
    monkeypatch.setattr(KISClient, '_token_store', lambda _: SimpleNamespace(load_token=token))
    monkeypatch.setattr(KISClient, '_wait_for_shared_request_slot', slot)
    send = Mock()
    client = httpx.Client
    monkeypatch.setattr(httpx, 'Client', lambda **kw: client(transport=httpx.MockTransport(send), **kw))
    return SimpleNamespace(send=send, slot=slot, token=token, guard=Mock())


def test_merger_dates_are_only_schedules(tmp_path, market):
    market.send.return_value = httpx.Response(200, json={'rt_cd': '0', 'output1': [{
        'record_date': '20251115', 'sht_cd': '005930', 'odd_amt_pay_dt': '2025/12/22',
        'cust_nm': 'A', 'opp_cust_nm': 'B', 'merge_rate': '0.00', 'extra': 'private',
    }]})
    assert daily_broker.collect_mergers(tmp_path, DAY, market.guard) == {'schedules': 1}
    req = market.send.call_args.args[0]
    assert req.method == 'GET'
    assert req.url.path == '/uapi/domestic-stock/v1/ksdinfo/merger-split'
    assert req.url.params['F_DT'] == '20251020' and req.url.params['T_DT'] == '20251218'
    assert req.headers['tr_id'] == 'HHKDB669104C0'
    assert req.headers['authorization'] == 'Bearer stub-cache'
    market.slot.assert_awaited_once()
    market.guard.assert_called_once()
    data = json.loads((tmp_path / 'merger-split.json').read_bytes())
    assert data['schedules'][0]['odd_amt_pay_dt'] == '2025/12/22'
    assert 'private' not in str(data) and 'stub-' not in str(data)
    assert datetime.fromisoformat(data['known_at']).tzinfo


def _estimate(symbol='A005930'):
    values = {f'data{i}': str(i) for i in range(1, 6)}
    return {'rt_cd': '0', 'output1': {'sht_cd': symbol, 'name1': 'private', 'estdate': '20251215'},
            'output2': [values] * 6, 'output3': [values] * 8,
            'output4': [{'dt': f'{year}.12' + ('E' if year >= 2025 else '')} for year in range(2022, 2027)]}


def test_separate_broker_opinions_and_unmapped_estimates(tmp_path, market):
    row = {'stck_bsop_date': '20251212', 'mbcr_name': 'KB', 'hts_goal_prc': '79000', 'name1': 'private'}
    market.send.side_effect = [httpx.Response(200, json={'rt_cd': '0', 'output': [row]}),
                               httpx.Response(200, json=_estimate())]
    assert daily_broker.collect_opinions(tmp_path, DAY, '005930', market.guard) == {'opinions': 1}
    assert market.send.call_count == 1
    assert daily_broker.collect_estimate(tmp_path, DAY, '005930', market.guard) == {'estimated_periods': 2}
    req1, req2 = [c.args[0] for c in market.send.call_args_list]
    assert req1.url.params['FID_INPUT_DATE_1'] == '20251212'
    assert req1.url.params['FID_INPUT_DATE_2'] == '20251218'
    assert req1.url.params['FID_INPUT_ISCD'] == req2.url.params['SHT_CD'] == '005930'
    assert [req.headers['tr_id'] for req in (req1, req2)] == ['FHKST663300C0', 'HHKST668300C0']
    assert market.slot.await_count == market.guard.call_count == 2
    opinion = json.loads((tmp_path / 'invest-opinion.json').read_bytes())
    estimate = json.loads((tmp_path / 'estimate-perform.json').read_bytes())
    assert opinion['opinions'][0]['mbcr_name'] == 'KB'
    assert estimate['output2'][0]['data4'] == '4'
    assert 'private' not in str((opinion, estimate))


def test_explicit_empty_pages_are_not_zero_forecasts(tmp_path, market):
    market.send.side_effect = [httpx.Response(200, json={'rt_cd': '0', 'output': []}),
                               httpx.Response(200, json={'rt_cd': '0', 'output1': {},
                                                        'output2': [], 'output3': [], 'output4': []})]
    assert daily_broker.collect_opinions(tmp_path, DAY, '005930', market.guard) == {'opinions': 0}
    assert daily_broker.collect_estimate(tmp_path, DAY, '005930', market.guard) == {'estimated_periods': 0}
    assert json.loads((tmp_path / 'estimate-perform.json').read_bytes())['output2'] == []


@pytest.mark.parametrize('failure', ['host', 'mock', 'token', 'busy', 'shared'])
def test_no_request_outside_guarded_cached_access(tmp_path, market, monkeypatch, failure):
    if failure == 'host':
        monkeypatch.setattr(settings, 'kis_base_url', 'https://example.org')
    if failure == 'mock':
        monkeypatch.setattr(settings, 'kis_use_mock', True)
    if failure == 'token':
        market.token.return_value = None
    if failure == 'busy':
        market.guard.side_effect = RuntimeError('busy')
    if failure == 'shared':
        market.slot.side_effect = RuntimeError('throttle')
    with pytest.raises(RuntimeError):
        daily_broker.collect_mergers(tmp_path, DAY, market.guard)
    market.send.assert_not_called()
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize('response', [
    httpx.Response(429), httpx.Response(403), httpx.Response(302, headers={'location': 'https://example.org'}),
    httpx.Response(200, json={'rt_cd': '1', 'msg_cd': 'EGW00201'}),
])
def test_refusal_stops_without_followup(tmp_path, market, response):
    market.send.return_value = response
    with pytest.raises(RuntimeError):
        daily_broker.collect_opinions(tmp_path, DAY, '005930', market.guard)
    assert market.send.call_count == 1
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize('response', [
    httpx.Response(200, content=b'X' * (2**20 + 1)),
    httpx.Response(200, json={'rt_cd': '0', 'output': [{'stck_bsop_date': '20251212', 'mbcr_name': 'stub-cache'}]}),
    httpx.Response(200, headers={'tr_cont': 'F'}, json={'rt_cd': '0', 'output': []}),
    httpx.Response(200, json={'rt_cd': '0', 'output': [{'stck_bsop_date': '20251211', 'mbcr_name': 'A'}]}),
    httpx.Response(200, json={'rt_cd': '0', 'output': [{'stck_bsop_date': '20251212', 'mbcr_name': 'A'}] * 101}),
    httpx.Response(200, json={'rt_cd': '0'}),
])
def test_incomplete_or_wrong_date_opinions_rejected(tmp_path, market, response):
    market.send.return_value = response
    with pytest.raises(ValueError):
        daily_broker.collect_opinions(tmp_path, DAY, '005930', market.guard)
    assert market.send.call_count == 1
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize('estimate', [_estimate('A000660'), dict(_estimate(), output4=[])])
def test_bad_estimate_keeps_only_the_good_opinions(tmp_path, market, estimate):
    row = {'stck_bsop_date': '20251212', 'mbcr_name': 'KB', 'hts_goal_prc': '79000'}
    market.send.side_effect = [httpx.Response(200, json={'rt_cd': '0', 'output': [row]}),
                               httpx.Response(200, json=estimate)]
    assert daily_broker.collect_opinions(tmp_path, DAY, '005930', market.guard) == {'opinions': 1}
    with pytest.raises(ValueError):
        daily_broker.collect_estimate(tmp_path, DAY, '005930', market.guard)
    assert json.loads((tmp_path / 'invest-opinion.json').read_bytes())['opinions'] == [row]
    assert not (tmp_path / 'estimate-perform.json').exists()


def test_shorter_observed_estimate_table_keeps_its_unmapped_rows(tmp_path, market):
    item = _estimate('A000660')
    item['output3'] = item['output3'][:3]
    market.send.return_value = httpx.Response(200, json=item)
    assert daily_broker.collect_estimate(tmp_path, DAY, '000660', market.guard) == {'estimated_periods': 2}
    assert json.loads((tmp_path / 'estimate-perform.json').read_bytes())['output3'] == item['output3']
    market.send.assert_called_once()


@pytest.mark.parametrize(('failure', 'transient'), [('token', True), ('server', True), ('throttle', False)])
def test_only_transient_market_failures_are_retryable(tmp_path, market, failure, transient):
    if failure == 'token':
        market.token.return_value = None
    elif failure == 'server':
        market.send.return_value = httpx.Response(503)
    else:
        market.send.return_value = httpx.Response(500, json={'rt_cd': '1', 'msg_cd': 'EGW00201'})
    with pytest.raises(RuntimeError) as caught:
        daily_broker.collect_estimate(tmp_path, DAY, '005930', market.guard)
    assert getattr(caught.value, 'retryable', False) is transient
    assert not list(tmp_path.iterdir())


def test_kis_period_labels_without_financial_rows_do_not_establish_forecasts(tmp_path, market):
    empty = _estimate('A462870')
    empty.update(output2=[], output3=[])
    market.send.return_value = httpx.Response(200, json=empty)
    assert daily_broker.collect_estimate(tmp_path, DAY, '462870', market.guard) == {'estimated_periods': 0}
    assert json.loads((tmp_path / 'estimate-perform.json').read_bytes())['output2'] == []
    empty['output3'] = _estimate()['output3']
    market.send.return_value = httpx.Response(200, json=empty)
    with pytest.raises(ValueError):
        daily_broker.collect_estimate(tmp_path, DAY, '462870', market.guard)


def test_opinion_window_splits_at_observed_silent_cap_without_counting_truncated_rows(tmp_path, market):
    def response(day, count):
        rows = [{'stck_bsop_date': day, 'mbcr_name': str(i)} for i in range(count)]
        return httpx.Response(200, json={'rt_cd': '0', 'output': rows})
    market.send.side_effect = [response('20251218', 100), response('20251212', 99), response('20251218', 9)]
    assert daily_broker.collect_opinions(tmp_path, DAY, '005930', market.guard) == {'opinions': 108}
    assert market.guard.call_count == 3
    parts = json.loads((tmp_path / 'invest-opinion.json').read_text())['parts']
    assert [(part['request']['FID_INPUT_DATE_1'], part['request']['FID_INPUT_DATE_2']) for part in parts] == [
        ('20251212', '20251215'), ('20251216', '20251218'),
    ]


def test_single_day_still_at_cap_is_not_published(tmp_path, market):
    rows = [{'stck_bsop_date': '20251212', 'mbcr_name': str(i)} for i in range(100)]
    market.send.return_value = httpx.Response(200, json={'rt_cd': '0', 'output': rows})
    with pytest.raises(ValueError, match='truncated'):
        daily_broker.collect_opinions(tmp_path, DAY, '005930', market.guard)
    assert market.guard.call_count == 4
    assert not list(tmp_path.iterdir())
