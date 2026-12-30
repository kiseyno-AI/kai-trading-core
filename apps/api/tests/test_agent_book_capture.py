import itertools
import json
from datetime import UTC, date, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import httpx
import pytest

from app.analytics import agent_book_capture as cap
from app.brokers.kis.client import KISClient, settings
from app.krx_archive import access, daily_broker

DAY = date(2026, 12, 24)
CODE = '005930'


@pytest.fixture
def lab(tmp_path, monkeypatch):
    tmp_path.chmod(0o700)
    lab = SimpleNamespace(root=tmp_path, time=datetime(2026, 12, 24, 9, 5, 1, tzinfo=access.KST))
    monkeypatch.setattr(access, 'now', lambda: lab.time)

    def advance(seconds):
        lab.time += timedelta(seconds=seconds)

    def reply(api, params, guard, *, before_send):
        guard()
        before_send()
        assert api == 'inquire-asking-price-exp-ccn'
        assert params['FID_COND_MRKT_DIV_CODE'] == 'J'
        body = {
            'rt_cd': '0',
            'output1': {'aspr_acpt_hour': lab.time.strftime('%H%M%S'), 'askp1': '10000', 'bidp1': '9990',
                        'askp_rsqn1': '23', 'bidp_rsqn1': '20', 'other': 'do-not-log'},
            'output2': {'stck_shrn_iscd': params['FID_INPUT_ISCD']},
        }
        return body, {'known_at': lab.time.isoformat(), 'request': params, 'sha256': 'a' * 64}

    lab.broker = daily_broker._get
    lab.reply = reply
    lab.get = Mock(side_effect=reply)
    monkeypatch.setattr(daily_broker, '_get', lab.get)
    lab.advance = advance
    monkeypatch.setattr(cap, 'sleep', advance)
    return lab


def test_optional_live_slot_and_private_as_of_roundtrip(lab):
    assert cap.capture(lab.root, DAY, 'entry', {CODE})['status'] == 'offline'
    assert cap.capture(lab.root, DAY, 'mark', {CODE}, online=True)['status'] == 'outside_slot'
    assert not list(lab.root.iterdir())
    lab.get.assert_not_called()
    result = cap.capture(lab.root, DAY, 'entry', {CODE}, online=True)
    assert result == {'status': 'complete', 'attempted': 1, 'captured': 1}
    path = lab.root / '2026-12-24-entry.json'
    assert path.stat().st_mode & 0o777 == 0o600
    assert 'do-not-log' not in path.read_text()
    assert 'receipt_day' in path.read_text()
    lab.get.assert_called_once()
    assert cap.captured_books(lab.root, DAY, 'entry', lab.time - timedelta(seconds=1)) == {}
    assert cap.captured_books(lab.root, DAY, 'mark', lab.time) == {}
    book = cap.captured_books(lab.root, DAY, 'entry', lab.time.astimezone(UTC))[CODE]
    assert book == cap.Book(lab.time, lab.time, 9990, 10000, 20, 23, CODE)


def collect(lab, *symbols, slot='entry'):
    return cap.capture(lab.root, DAY, slot, set(symbols or (CODE,)), online=True)


@pytest.mark.parametrize(('slot', 'limit', 'hour', 'minute'), [('entry', 20, 9, 5), ('mark', 40, 15, 10)])
def test_durable_budget_sleep_after_receipt_across_invocations(lab, slot, limit, hour, minute):
    lab.time = lab.time.replace(hour=hour, minute=minute)
    sent = []

    def slow(*args, **kwargs):
        sent.append(lab.time)
        lab.advance(1)
        return lab.reply(*args, **kwargs)

    lab.get.side_effect = slow
    assert collect(lab, slot=slot)['captured'] == 1
    assert collect(lab, slot=slot)['status'] == 'reused'
    more = [f'{i:06}' for i in range(1, limit + 2)]
    assert collect(lab, *more, slot=slot)['captured'] == limit - 1
    assert collect(lab, '888888', slot=slot)['status'] == 'limited'
    assert len(sent) == limit
    assert all(b - a >= timedelta(seconds=4) for a, b in itertools.pairwise(sent))


def test_interrupted_request_leaves_durable_reservation_and_no_concurrent_send(lab):
    def interrupted(*args, **kwargs):
        state = json.loads((lab.root / '2026-12-24-entry.json').read_text())['state']
        assert state['attempts'][CODE]['status'] == 'reserved'
        assert collect(lab, '000660')['status'] == 'busy'
        raise KeyboardInterrupt

    lab.get.side_effect = interrupted
    with pytest.raises(KeyboardInterrupt):
        collect(lab)
    assert collect(lab, CODE, '000660')['status'] == 'halted'
    lab.get.assert_called_once()


@pytest.mark.parametrize('error', [RuntimeError('KIS rate limit reached'), RuntimeError('KIS request refused'),
                                   daily_broker.BrokerUnavailable('token unavailable')])
def test_broker_fault_opens_a_persistent_circuit_without_sensitive_data(lab, error):
    lab.get.side_effect = error
    assert collect(lab, CODE, '000660')['status'] == 'halted'
    assert collect(lab, '000001')['status'] == 'halted'
    lab.get.assert_called_once()
    assert str(error) not in (lab.root / '2026-12-24-entry.json').read_text()


def test_no_send_if_shared_rate_limiter_waits_past_window_or_budget_delay_exceeds_it(lab):
    lab.time = lab.time.replace(minute=9, second=57)
    assert collect(lab, '005930', '000660')['captured'] == 1
    lab.get.assert_called_once()


def test_slot_rechecked_after_waiting_for_shared_limiter(lab):
    def wait(api, params, guard, *, before_send):
        guard()
        lab.time = lab.time.replace(minute=10)
        before_send()
        pytest.fail('late request')

    lab.get.side_effect = wait
    assert collect(lab, '005930', '000660')['captured'] == 0
    lab.get.assert_called_once()


@pytest.mark.parametrize(('section', 'key', 'value'), [
    ('output1', 'stck_shrn_iscd', '000660'), ('output2', 'stck_shrn_iscd', '000660'),
    ('output1', 'bsop_date', '20261223'), ('output2', 'stck_bsop_date', '20261228'),
    ('output2', 'fid_cond_mrkt_div_code', 'NX'), ('output1', 'aspr_acpt_hour', '090502'),
    ('output2', 'stck_shrn_iscd', None), ('output1', 'aspr_acpt_hour', '090457'),
    ('output1', 'askp_rsqn1', '0'), ('output1', 'bidp1', '10000'),
    ('meta', 'known_at', '2026-12-24T09:05:01'), ('meta', 'known_at', '2026-12-24T09:05:02+09:00'),
    ('meta', 'known_at', '2026-12-24T09:05:00+09:00'), ('meta', 'request', {}),
])
def test_no_conflicting_identity_stale_future_or_wrong_market_evidence(lab, section, key, value):
    def wrong(*args, **kwargs):
        body, meta = lab.reply(*args, **kwargs)
        (meta if section == 'meta' else body[section])[key] = value
        return body, meta

    lab.get.side_effect = wrong
    assert collect(lab)['captured'] == 0
    assert cap.captured_books(lab.root, DAY, 'entry', lab.time + timedelta(hours=1)) == {}
    collect(lab)
    lab.get.assert_called_once()


def test_reject_stale_symbol_only_and_require_receipt_day_or_consistent_broker_date(lab):
    def mixed(*args, **kwargs):
        body, meta = lab.reply(*args, **kwargs)
        body['output2']['stck_bsop_date'] = '20261224'
        if body['output2']['stck_shrn_iscd'] == '000660':
            body['output1']['aspr_acpt_hour'] = '090458'
        return body, meta

    lab.get.side_effect = mixed
    assert collect(lab, CODE, '000660') == {'status': 'partial', 'attempted': 2, 'captured': 1}
    assert list(cap.captured_books(lab.root, DAY, 'entry', lab.time)) == [CODE]
    assert 'broker_day' in (lab.root / '2026-12-24-entry.json').read_text()


def test_refuse_unsafe_storage_and_tampered_or_replayed_rows(lab):
    path = lab.root / '2026-12-24-entry.json'
    assert collect(lab)['captured'] == 1
    original = path.read_text()
    path.write_text(original.replace('10000', '11000'))
    assert cap.captured_books(lab.root, DAY, 'entry', lab.time) == {}
    with pytest.raises(ValueError):
        collect(lab, '000660')
    path.write_text(original)
    path.chmod(0o644)
    assert cap.captured_books(lab.root, DAY, 'entry', lab.time) == {}
    path.chmod(0o600)
    other = path.with_name('copy')
    path.rename(other)
    path.symlink_to(other)
    assert cap.captured_books(lab.root, DAY, 'entry', lab.time) == {}
    with pytest.raises(ValueError):
        collect(lab, '000660')
    lab.get.assert_called_once()


def test_lock_symlinks_bad_symbols_and_non_sessions_never_reach_provider(lab):
    with pytest.raises(ValueError):
        collect(lab, CODE, 'oops')
    assert cap.capture(lab.root, date(2026, 12, 25), 'entry', {CODE}, online=True)['status'] == 'outside_slot'
    (lab.root / '.2026-12-24-entry.json.lock').symlink_to(lab.root / 'target')
    with pytest.raises(ValueError):
        collect(lab)
    assert not (lab.root / 'target').exists()
    lab.get.assert_not_called()


def test_real_archive_adapter_uses_only_cached_access_shared_slot_and_one_get(lab, monkeypatch):
    monkeypatch.setattr(daily_broker, '_get', lab.broker)
    monkeypatch.setattr(daily_broker, 'now', lambda: lab.time)
    monkeypatch.setattr(settings, 'kis_use_mock', False)
    monkeypatch.setattr(settings, 'kis_base_url', 'https://openapi.koreainvestment.com:9443')
    monkeypatch.setattr(settings, 'kis_app_key', 'stub-app-key')
    monkeypatch.setattr(settings, 'kis_app_secret', 'stub-app-secret')
    token = Mock(return_value=SimpleNamespace(access_token='stub-cache'))
    slot = AsyncMock()
    monkeypatch.setattr(KISClient, '_token_store', lambda _: SimpleNamespace(load_token=token))
    monkeypatch.setattr(KISClient, '_wait_for_shared_request_slot', slot)
    body = {
        'rt_cd': '0',
        'output1': {'aspr_acpt_hour': '090501', 'askp1': '10000', 'bidp1': '9990',
                    'askp_rsqn1': '23', 'bidp_rsqn1': '20'},
        'output2': {'stck_shrn_iscd': CODE},
    }
    send = Mock(return_value=httpx.Response(200, json=body))
    client = httpx.Client
    monkeypatch.setattr(httpx, 'Client', lambda **kw: client(transport=httpx.MockTransport(send), **kw))
    assert collect(lab)['status'] == 'complete'
    token.assert_called_once()
    slot.assert_awaited_once()
    send.assert_called_once()
    req = send.call_args.args[0]
    assert req.method == 'GET' and req.headers['tr_id'] == 'FHKST01010200'
    assert req.url.params['FID_INPUT_ISCD'] == CODE and req.url.params['FID_COND_MRKT_DIV_CODE'] == 'J'
    assert 'stub-' not in (lab.root / '2026-12-24-entry.json').read_text()


def test_stale_temporary_path_cannot_break_a_new_slot(lab):
    old = lab.root / f'.{DAY}-entry.json.{cap.os.getpid()}.tmp'
    old.write_text('stale')
    assert collect(lab)['captured'] == 1
    assert old.read_text() == 'stale'
