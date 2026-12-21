"""Run the standalone KRX auction sampler against a synthetic KIS transport."""

import json
import os
from datetime import datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import httpx
import pytest

from app.brokers.kis.client import KISClient, settings
from app.krx_archive import access, daily_broker, preopen_auction


@pytest.fixture
def auction(monkeypatch, tmp_path):
    root = tmp_path / 'auctions'
    root.mkdir(mode=0o700)
    market = SimpleNamespace(
        root=root,
        time=datetime(2026, 12, 21, 8, 51, 2, tzinfo=access.KST),
        slot=AsyncMock(),
        pause=Mock(),
        token=Mock(return_value=SimpleNamespace(access_token='stub-cache')),
        send=Mock(),
    )
    monkeypatch.setattr(preopen_auction, 'sleep', market.pause)
    monkeypatch.setattr(access, 'now', lambda: market.time)
    monkeypatch.setattr(daily_broker, 'now', lambda: market.time)
    monkeypatch.setattr(settings, 'kis_use_mock', False)
    monkeypatch.setattr(settings, 'kis_base_url', 'https://openapi.koreainvestment.com:9443')
    monkeypatch.setattr(settings, 'kis_app_key', 'stub-app-key')
    monkeypatch.setattr(settings, 'kis_app_secret', 'stub-app-secret')
    monkeypatch.setattr(KISClient, '_token_store', lambda _: SimpleNamespace(load_token=market.token))
    monkeypatch.setattr(KISClient, '_wait_for_shared_request_slot', market.slot)
    client = httpx.Client
    monkeypatch.setattr(httpx, 'Client', lambda **kw: client(transport=httpx.MockTransport(market.send), **kw))
    return market


@pytest.mark.parametrize('stamp', [
    '2026-12-21T08:50', '2026-12-21T08:52', '2026-12-21T09:00', '2026-12-21T09:59',
    '2026-12-20T08:51', '2026-12-25T08:51', '2027-01-04T08:51',
])
def test_outside_slots_no_token_lookup_or_files(auction, stamp):
    auction.time = datetime.fromisoformat(stamp).replace(tzinfo=access.KST)
    assert preopen_auction.run(auction.root) == {'status': 'outside_slot'}
    auction.token.assert_not_called()
    auction.send.assert_not_called()
    assert not list(auction.root.iterdir())


def _response(request, stamp='085100'):
    return httpx.Response(200, json={
        'rt_cd': '0',
        'output1': {'aspr_acpt_hour': stamp, 'askp1': '42000', 'bidp1': '41995',
                    'askp_rsqn1': '523', 'bidp_rsqn1': '455', 'other': 'private'},
        'output2': {'stck_shrn_iscd': request.url.params['FID_INPUT_ISCD'], 'antc_cnpr': '42000',
                    'antc_vol': '13020'},
    })


def test_single_slot_preserves_indicative_data_without_issuing_tokens_or_replaying(auction):
    auction.send.side_effect = _response
    assert preopen_auction.run(auction.root)['status'] == 'complete'
    assert preopen_auction.run(auction.root)['status'] == 'reused'
    assert auction.send.call_count == auction.token.call_count == auction.slot.await_count == 2
    auction.pause.assert_called_once_with(2)
    for call, symbol in zip(auction.send.call_args_list, ('069500', '114260'), strict=True):
        req = call.args[0]
        assert req.method == 'GET' and req.url.host == 'openapi.koreainvestment.com'
        assert req.url.path == '/uapi/domestic-stock/v1/quotations/inquire-asking-price-exp-ccn'
        assert dict(req.url.params) == {'FID_COND_MRKT_DIV_CODE': 'J', 'FID_INPUT_ISCD': symbol}
        assert req.headers['tr_id'] == 'FHKST01010200'
        assert req.headers['authorization'] == 'Bearer stub-cache'
        path = auction.root / f'2026-12-21/0851-{symbol}.json'
        assert not path.stat().st_mode & 0o077
        row = json.loads(path.read_bytes())
        assert row['status'] == 'captured'
        assert row['symbol'] == symbol and row['market'] == 'J'
        assert row['observed_at'] == '2026-12-21T08:51:02+09:00'
        assert row['aspr_acpt_hour'] == '085100'
        assert row['quote'] == {
            'askp1': 42000, 'bidp1': 41995, 'askp_rsqn1': 523, 'bidp_rsqn1': 455,
            'antc_cnpr': 42000, 'antc_vol': 13020, 'antc_cnqn': None,
        }
        assert 'private' not in str(row) and 'stub-' not in str(row)


@pytest.mark.parametrize(('section', 'field'), [
    ('output1', 'askp1'), ('output1', 'bidp1'), ('output1', 'askp_rsqn1'), ('output1', 'bidp_rsqn1'),
    ('output2', 'antc_cnpr'), ('output2', 'antc_vol'), ('output2', 'antc_cnqn'),
])
def test_reported_zero_is_preserved_separately_from_usable_quotes_and_missing_quantity(auction, section, field):
    def respond(request):
        data = _response(request).json()
        if request.url.params['FID_INPUT_ISCD'] == '069500':
            data[section][field] = '0'
        return httpx.Response(200, json=data)

    auction.send.side_effect = respond
    assert preopen_auction.run(auction.root) == {'status': 'partial', 'results': ['incomplete', 'captured']}
    folder = auction.root / '2026-12-21'
    row = json.loads((folder / '0851-069500.json').read_bytes())
    assert row['status'] == 'incomplete' and 'quote' not in row
    assert row['partial_quote'][field] == 0 and row['aspr_acpt_hour'] == '085100'
    other = json.loads((folder / '0851-114260.json').read_bytes())
    assert other['quote']['antc_cnqn'] is None


@pytest.mark.parametrize(('key', 'value'), [
    ('kis_use_mock', True), ('kis_base_url', 'https://example.invalid'),
])
def test_non_production_configuration_never_opens_token_store_or_sends(auction, monkeypatch, key, value):
    monkeypatch.setattr(settings, key, value)
    store = Mock()
    monkeypatch.setattr(KISClient, '_token_store', store)
    assert preopen_auction.run(auction.root) == {'status': 'partial', 'results': ['unavailable', 'unavailable']}
    store.assert_not_called()
    auction.token.assert_not_called()
    auction.slot.assert_not_awaited()
    auction.send.assert_not_called()


@pytest.mark.parametrize(('section', 'field', 'value', 'status'), [
    ('output1', 'aspr_acpt_hour', '085442', 'stale'),  # 76 seconds before receipt
    ('output1', 'aspr_acpt_hour', '085458', 'stale'),  # exactly one minute
    ('output1', 'aspr_acpt_hour', '085559', 'invalid'),
    ('output1', 'aspr_acpt_hour', '086000', 'invalid'),
    ('output1', 'aspr_acpt_hour', '0858', 'invalid'),
    ('output1', 'bidp_rsqn1', '-2', 'invalid'),
    ('output2', 'antc_cnpr', '42.1', 'invalid'),
    ('output2', 'antc_cnpr', False, 'invalid'),
    ('output2', 'stck_shrn_iscd', '114260', 'invalid'),
    ('output2', 'stck_shrn_iscd', None, 'invalid'),
    ('output2', 'stck_bsop_date', '20261218', 'invalid'),
    ('output1', 'fid_cond_mrkt_div_code', 'NX', 'invalid'),
])
def test_one_bad_book_cannot_pollute_the_other_or_be_retried(auction, section, field, value, status):
    auction.time = auction.time.replace(minute=55, second=58)

    def respond(request):
        data = _response(request, '085557').json()
        if request.url.params['FID_INPUT_ISCD'] == '069500':
            data[section][field] = value
        data['output2']['antc_cnqn'] = '19'
        return httpx.Response(200, json=data)

    auction.send.side_effect = respond
    assert preopen_auction.run(auction.root) == {'status': 'partial', 'results': [status, 'captured']}
    assert preopen_auction.run(auction.root)['status'] == 'reused'
    assert auction.send.call_count == 2
    folder = auction.root / '2026-12-21'
    bad = json.loads((folder / '0855-069500.json').read_bytes())
    assert bad['status'] == status and 'quote' not in bad
    if status == 'stale':
        assert bad['aspr_acpt_hour'] == value and bad['observed_at'] == auction.time.isoformat()
    good = json.loads((folder / '0855-114260.json').read_bytes())
    assert good['quote']['antc_cnqn'] == 19
    assert good['quote']['antc_vol'] == 13020


@pytest.mark.parametrize('case', ['no_token', 'busy', 'timeout', 'refusal', 'wrong_body'])
def test_failure_consumes_its_slot_without_cancelling_the_next_symbol(auction, case):
    if case == 'no_token':
        auction.token.side_effect = [None, auction.token.return_value]
    if case == 'busy':
        auction.slot.side_effect = [TimeoutError('private'), None]

    def respond(request):
        if request.url.params['FID_INPUT_ISCD'] == '069500':
            if case == 'timeout':
                raise httpx.ReadTimeout('private')
            if case == 'refusal':
                return httpx.Response(403, text='private')
            return httpx.Response(200, json={'rt_cd': '0', 'output2': {'unexpected': 'private'}})
        return _response(request)

    auction.send.side_effect = respond
    summary = preopen_auction.run(auction.root)
    assert summary['status'] == 'partial'
    assert summary['results'][1] == 'captured'
    assert preopen_auction.run(auction.root)['status'] == 'reused'
    assert auction.send.call_count == (1 if case in ('no_token', 'busy') else 2)
    data = (auction.root / '2026-12-21/0851-069500.json').read_text()
    assert 'private' not in data + str(summary) and 'stub-' not in data + str(summary)


@pytest.mark.parametrize('delay', ['admission', 'response'])
def test_clock_crossing_open_blocks_outstanding_requests_and_late_data(auction, delay):
    auction.time = auction.time.replace(minute=59, second=59)

    def advance(*args, **kwargs):
        auction.time += timedelta(seconds=1)

    if delay == 'admission':
        auction.slot.side_effect = advance

    def respond(request):
        advance()
        return _response(request, '085959')

    auction.send.side_effect = respond
    assert preopen_auction.run(auction.root)['status'] == 'partial'
    assert auction.send.call_count == (1 if delay == 'response' else 0)
    assert not any('quote' in json.loads(p.read_bytes()) for p in auction.root.glob('*/*.json'))


def test_special_open_repeated_ticks_reserve_six_requests_in_total(auction):
    def respond(request):
        assert preopen_auction.run(auction.root)['status'] == 'busy'
        return _response(request, auction.time.strftime('%H%M%S'))

    auction.send.side_effect = respond
    for minute in (51, 55, 59):
        auction.time = datetime(2027, 1, 4, 9, minute, 1, tzinfo=access.KST)
        assert preopen_auction.run(auction.root)['status'] == 'complete'
        assert preopen_auction.run(auction.root)['status'] == 'reused'
    assert auction.send.call_count == 6


def test_interrupted_attempt_cannot_repeat_the_request(auction):
    auction.send.side_effect = KeyboardInterrupt()
    with pytest.raises(KeyboardInterrupt):
        preopen_auction.run(auction.root)
    auction.send.side_effect = _response
    preopen_auction.run(auction.root)
    assert [c.args[0].url.params['FID_INPUT_ISCD'] for c in auction.send.call_args_list] == ['069500', '114260']
    assert json.loads((auction.root / '2026-12-21/0851-069500.json').read_bytes())['status'] == 'reserved'


@pytest.mark.parametrize('unsafe', ['credentials', 'root', 'day'])
def test_cli_rejects_public_credentials_and_unsafe_storage(auction, unsafe, tmp_path, capsys):
    path = tmp_path / 'credentials'
    path.write_text('UNRELATED_TOKEN=private')
    path.chmod(0o644 if unsafe == 'credentials' else 0o600)
    if unsafe == 'root':
        auction.root.chmod(0o755)
    if unsafe == 'day':
        (auction.root / '2026-12-21').symlink_to(tmp_path)
    assert preopen_auction.main(['--root', str(auction.root), '--credentials', str(path)]) == 1
    assert json.loads(capsys.readouterr().out) == {'status': 'error'}
    auction.token.assert_not_called()
    auction.send.assert_not_called()


def test_cli_reports_only_status_and_never_loads_unrelated_secrets(auction, capsys, tmp_path, monkeypatch):
    path = tmp_path / 'credentials'
    path.write_text('KIS_APP_KEY=stub-key\nUNRELATED_TOKEN=private')
    path.chmod(0o600)
    monkeypatch.setenv('KIS_APP_KEY', 'previous')
    monkeypatch.delenv('UNRELATED_TOKEN', raising=False)
    auction.send.side_effect = _response
    assert preopen_auction.main(['--root', str(auction.root), '--credentials', str(path)]) == 0
    assert json.loads(capsys.readouterr().out) == {'status': 'complete', 'results': ['captured', 'captured']}
    assert os.environ['KIS_APP_KEY'] == 'stub-key'
    assert 'UNRELATED_TOKEN' not in os.environ
