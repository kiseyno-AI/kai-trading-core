from datetime import datetime, timedelta

import pytest

from app.analytics.short_sample import capture_sample, load_sample
from app.krx_archive import access, daily_broker

AT = datetime(2026, 12, 21, 9, 5, 5, tzinfo=access.KST)
SESSION = AT.date()
CODES = {'005930', '000660'}
LATER = AT + timedelta(seconds=1)


def quote(code, **changes):
    return {
        'inter_shrn_iscd': code, 'inter2_oprc': '10000', 'inter2_prpr': '10100',
        'inter2_prdy_clpr': '8000', 'acml_vol': '100', 'inter2_askp': '10010',
        'inter2_bidp': '9990', **changes,
    }


@pytest.fixture
def provider(monkeypatch, tmp_path):
    tmp_path.chmod(0o700)
    monkeypatch.setattr(access, 'now', lambda: AT)
    calls = []
    rows = [quote(code) for code in CODES]

    def get(api, params, guard, *, before_send):
        assert api == 'intstock-multprice'
        assert before_send is guard
        guard()
        before_send()
        calls.append(params)
        return {'rt_cd': '0', 'output': rows}, {'known_at': AT.isoformat(), 'request': params, 'sha256': 'a' * 64}

    monkeypatch.setattr(daily_broker, '_get', get)
    return calls, rows


def test_batch_is_frozen_once_and_bound_to_requested_set(tmp_path, provider):
    calls, _ = provider
    assert daily_broker._APIS['intstock-multprice'] == ('quotations', 'FHKST11300006')
    assert capture_sample(tmp_path, SESSION, CODES) == {'status': 'captured', 'captured': 2}
    assert capture_sample(tmp_path, SESSION, {'000660'})['status'] == 'reserved'
    assert calls == [{
        'FID_COND_MRKT_DIV_CODE_1': 'J', 'FID_INPUT_ISCD_1': '000660',
        'FID_COND_MRKT_DIV_CODE_2': 'J', 'FID_INPUT_ISCD_2': '005930',
    }]
    assert load_sample(tmp_path, SESSION, CODES, AT) == {}
    assert load_sample(tmp_path, SESSION, {'000660'}, LATER) == {}
    result = load_sample(tmp_path, SESSION, CODES, LATER)
    assert set(result) == CODES
    assert result['000660'] == {
        'status': 'receipt_only', 'received_at': AT.isoformat(),
        'halt_status_unverified': True, 'business_day_unverified': True,
        'open_to_snapshot_bps': 100, 'quoted_spread_bps': 20, 'gap_bps': 2500,
    }


@pytest.mark.parametrize('invalid', [
    {'trht_yn': 'Y'}, {'mrkt_trtm_cls_name': '매매거래정지'}, {'mrkt_trtm_cls_name': '정리매매'},
    {'mrkt_trtm_cls_name': '단기과열 단일가'}, {'hour_cls_code': '장종료'},
    {'acml_vol': '0'}, {'acml_vol': None}, {'inter2_prpr': '0'}, {'inter2_askp': '9990'},
    {'inter2_bidp': '10020'}, {'inter2_oprc': '1.1'}, {'bsop_date': '20261218'},
    {'inter2_bidp': '9991'}, {'inter2_askp': None}, {'inter2_oprc': '0'},
])
def test_bad_rows_do_not_supplant_other_symbols(tmp_path, provider, invalid):
    _, rows = provider
    rows[:] = [quote('005930', **invalid), quote('000660', inter2_prdy_clpr=''), quote('000001')]
    assert capture_sample(tmp_path, SESSION, CODES) == {'status': 'partial', 'captured': 1}
    result = load_sample(tmp_path, SESSION, CODES, LATER)
    assert set(result) == {'000660'}
    assert result['000660']['gap_bps'] is None


def test_ambiguous_duplicates_and_unrequested_codes_are_excluded(tmp_path, provider):
    _, rows = provider
    rows.extend([quote('005930', acml_vol='0'), quote('005930'), quote('000001')])
    assert capture_sample(tmp_path, SESSION, CODES)['status'] == 'partial'
    assert set(load_sample(tmp_path, SESSION, CODES, LATER)) == {'000660'}


@pytest.mark.parametrize('offset', [-6, 55, 86400])
def test_outside_the_single_slot_does_not_consume_the_request(tmp_path, provider, monkeypatch, offset):
    calls, _ = provider
    monkeypatch.setattr(access, 'now', lambda: AT + timedelta(seconds=offset))
    assert capture_sample(tmp_path, SESSION, CODES)['status'] == 'outside_slot'
    assert not calls and not list(tmp_path.iterdir())


def test_failed_claim_cannot_be_retried_or_leak_provider_errors(tmp_path, provider, monkeypatch):
    def fail(*args, **kwargs):
        assert capture_sample(tmp_path, SESSION, CODES)['status'] == 'reserved'
        raise RuntimeError('simulated secret')

    monkeypatch.setattr(daily_broker, '_get', fail)
    assert capture_sample(tmp_path, SESSION, CODES) == {'status': 'unavailable', 'captured': 0}
    assert capture_sample(tmp_path, SESSION, CODES)['status'] == 'reserved'
    assert all(b'simulated secret' not in f.read_bytes() for f in tmp_path.iterdir())
    assert load_sample(tmp_path, SESSION, CODES, LATER) == {}


def test_expired_window_during_shared_slot_wait_does_not_send(tmp_path, provider, monkeypatch):
    sent = []

    def delay(api, params, guard, *, before_send):
        guard()
        monkeypatch.setattr(access, 'now', lambda: AT + timedelta(seconds=55))
        before_send()
        sent.append(params)

    monkeypatch.setattr(daily_broker, '_get', delay)
    assert capture_sample(tmp_path, SESSION, CODES)['status'] == 'unavailable'
    assert not sent


def test_aborted_call_stays_consumed(tmp_path, provider, monkeypatch):
    def stop(*args, **kwargs):
        raise KeyboardInterrupt

    monkeypatch.setattr(daily_broker, '_get', stop)
    with pytest.raises(KeyboardInterrupt):
        capture_sample(tmp_path, SESSION, CODES)
    assert capture_sample(tmp_path, SESSION, CODES)['status'] == 'reserved'


@pytest.mark.parametrize('bad', [set(), {'5930'}, {'00012a'}, {f'{n:06}' for n in range(31)}])
def test_noncanonical_or_over_limit_batch_never_calls(tmp_path, provider, bad):
    with pytest.raises(ValueError):
        capture_sample(tmp_path, SESSION, bad)
    assert not provider[0] and not list(tmp_path.iterdir())


@pytest.mark.parametrize('suffix', ['reserved', 'json'])
def test_modified_or_public_files_cannot_feed_research(tmp_path, provider, suffix):
    assert capture_sample(tmp_path, SESSION, CODES)['status'] == 'captured'
    path = tmp_path / f'short-{SESSION}.{suffix}'
    assert path.stat().st_mode & 0o077 == 0
    path.chmod(0o644)
    assert load_sample(tmp_path, SESSION, CODES, LATER) == {}
    path.chmod(0o600)
    path.write_bytes(path.read_bytes().replace(b'09:05:05', b'09:05:04'))
    assert load_sample(tmp_path, SESSION, CODES, LATER) == {}
    assert capture_sample(tmp_path, SESSION, CODES)['status'] == 'reserved'


def test_linked_storage_cannot_consume_a_request(tmp_path, provider):
    private = tmp_path / 'private'
    private.mkdir(mode=0o700)
    (private / 'capture').mkdir(mode=0o700)
    alias = tmp_path / 'link'
    alias.symlink_to(private)
    with pytest.raises(ValueError):
        capture_sample(alias / 'capture', SESSION, CODES)
    assert not provider[0]


@pytest.mark.parametrize('changes', [
    {'request': {}}, {'sha256': 'bad'}, {'known_at': '2026-12-21T09:05:05'},
    {'known_at': '2026-12-21T09:05:04+09:00'}, {'known_at': '2026-12-21T09:06:00+09:00'},
])
def test_unverified_response_or_late_receipt_stays_consumed(tmp_path, provider, monkeypatch, changes):
    fetch = daily_broker._get

    def mismatched(*args, **kwargs):
        body, meta = fetch(*args, **kwargs)
        monkeypatch.setattr(access, 'now', lambda: AT + timedelta(minutes=1))
        return body, meta | changes

    monkeypatch.setattr(daily_broker, '_get', mismatched)
    assert capture_sample(tmp_path, SESSION, CODES)['status'] == 'unavailable'
    assert not load_sample(tmp_path, SESSION, CODES, LATER + timedelta(minutes=1))
    assert len(list(tmp_path.iterdir())) == 1


def test_receipt_flags_distinguish_supplied_fields_from_an_unknown_status(tmp_path, provider):
    _, rows = provider
    rows[:] = [quote('005930', trht_yn='N', bsop_date='20261221'), quote('000660', trht_yn='N')]
    capture_sample(tmp_path, SESSION, CODES)
    result = load_sample(tmp_path, SESSION, CODES, LATER)
    assert result['005930']['status'] == 'receipt_only'
    assert result['005930']['halt_status_unverified'] is False
    assert result['005930']['business_day_unverified'] is False
    assert result['000660']['business_day_unverified'] is True
