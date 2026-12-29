from datetime import datetime, timedelta

import pytest

from app.analytics import event_receipts as receipts
from app.analytics.short_disclosures import disclosure_panel
from app.krx_archive.access import KST
from tests.test_short_disclosures import (
    BEFORE,
    CORP,
    DAY,
    ID,
    SESSION,
    TITLE,
    attach,
    clocks,
    record,
)


@pytest.fixture
def gap(tmp_path, monkeypatch):
    root = tmp_path / 'event-receipts'
    root.mkdir(mode=0o700)
    item = {'receipt_no': ID, 'corp_code': CORP, 'report_name': TITLE,
            'displayed_minute_kst': '2026-12-24T15:48+09:00'}
    daily = tmp_path / 'daily'
    stamp = datetime(2026, 12, 24, 22, tzinfo=KST)
    clocks(daily, [item], stamp)
    attach(daily, {k: v for k, v in item.items() if k != 'report_name'}, stamp=stamp + timedelta(minutes=1))
    monkeypatch.setattr(receipts.access, 'now', lambda: BEFORE - timedelta(minutes=32))
    monkeypatch.setattr(receipts, '_present', lambda numbers: set())
    client = receipts.DartClient()
    client.api_key = 'test-only'
    client.base_url = 'https://opendart.fss.or.kr/api'
    monkeypatch.setattr(receipts, 'DartClient', lambda: client)
    calls = []
    rows = [{'rcept_no': ID, 'corp_code': CORP, 'corp_name': '삼성전자', 'corp_cls': 'Y',
                 'stock_code': '005930', 'report_nm': TITLE, 'rcept_dt': '20261224', 'rm': ''}]

    async def fetch(**request):
        calls.append(request)
        return {'status': '000', 'list': rows, 'total_count': len(rows), 'page_no': 1, 'page_count': 100, 'total_page': 1}

    monkeypatch.setattr(client, 'fetch_disclosure_list', fetch)
    return (root, tmp_path, SESSION), calls, rows


def test_prospective_issuer_gap_is_sealed_once_without_backdating(gap):
    args, calls, _ = gap
    assert receipts.prepare(*args)['captured'] == 1
    assert receipts.prepare(*args)['status'] == 'already_attempted'
    assert calls == [{'corp_code': CORP, 'bgn_de': '20261224', 'end_de': '20261228',
                          'page_count': 100, 'page_no': 1, 'last_reprt_at': 'N'}]
    assert receipts.supplement(*args, BEFORE - timedelta(minutes=32), []) == []
    rows = receipts.supplement(*args, BEFORE, [])
    assert rows[0]['created_at'] == rows[0]['updated_at'] == BEFORE - timedelta(minutes=32)
    panel = disclosure_panel(args[1] / 'daily', SESSION, BEFORE, rows)
    assert panel['symbols']['005930'][0]['basis'] == 'document'
    existing = [record(remark='정')]
    assert receipts.supplement(*args, BEFORE, existing) == existing


def test_no_provider_without_a_real_gap_or_first_attempt(gap, monkeypatch):
    args, calls, _ = gap
    root, archive, _ = args
    root.rmdir()
    assert receipts.supplement(*args, BEFORE, []) == []
    monkeypatch.setattr(receipts, '_present', lambda numbers: {ID})
    assert receipts.prepare(*args)['status'] == 'covered'
    monkeypatch.setattr(receipts, '_present', lambda numbers: set())
    (archive / 'daily' / str(DAY) / f'material-{ID}' / 'document.json').unlink()
    assert receipts.prepare(*args)['status'] == 'no_documents'
    monkeypatch.setattr(receipts.access, 'now', lambda: BEFORE)
    assert receipts.prepare(*args)['status'] == 'outside_slot'
    assert not calls


@pytest.mark.parametrize('patch', [
    {'corp_code': '12345679'}, {'corp_cls': 'E'}, {'stock_code': '123'}, {'report_nm': '해지'},
    {'rcept_dt': '20261225'}, {'rcept_no': '20261224000111'}, {'rm': '정'}, {'rm': '철'},
    {'corp_name': 'test-only'},
])
def test_only_original_provider_mapping_is_usable(gap, patch):
    args, _, rows = gap
    rows[0].update(patch)
    assert receipts.prepare(*args)['captured'] == 0
    assert receipts.supplement(*args, BEFORE, []) == []


@pytest.mark.parametrize('second', [
    {'report_nm': '[정정]주요사항보고서'}, {'report_nm': '단일판매ㆍ공급계약해지'},
    {'report_nm': '임원변경', 'stock_code': '005935'}, {'report_nm': '대표변경', 'corp_name': '다른 회사'},
])
def test_corrections_and_ambiguous_issuers_prevent_supplement(gap, second):
    args, _, rows = gap
    rows.append({**rows[0], 'rcept_no': '20261228000120', 'rcept_dt': '20261228', **second})
    assert receipts.prepare(*args)['captured'] == 0
    assert receipts.supplement(*args, BEFORE, []) == []


def test_tampering_or_inconsistent_database_identity_retains_existing_rows(gap):
    args, _, _ = gap
    assert receipts.prepare(*args)['captured'] == 1
    existing = [record(rcept_no='20261223000456', stock_code='005935')]
    assert receipts.supplement(*args, BEFORE, existing) == existing
    (args[0] / f'{SESSION}.json').write_text('{}')
    assert receipts.supplement(*args, BEFORE, []) == []


def test_failure_consumes_attempt_without_persisting_provider_error(gap, monkeypatch):
    args, _, _ = gap
    client = receipts.DartClient()

    async def unavailable(**request):
        raise RuntimeError('provider returned nonpublic content')

    monkeypatch.setattr(client, 'fetch_disclosure_list', unavailable)
    assert receipts.prepare(*args) == {'status': 'unavailable'}
    assert receipts.prepare(*args) == {'status': 'already_attempted'}
    assert receipts.supplement(*args, BEFORE, []) == []


def test_unavailable_database_never_assumes_a_gap(gap, monkeypatch):
    args, calls, _ = gap

    def disconnected(numbers):
        raise ConnectionError

    monkeypatch.setattr(receipts, '_present', disconnected)
    assert receipts.prepare(*args) == {'status': 'unavailable'}
    assert not calls
    assert receipts.supplement(*args, BEFORE, []) == []


def test_missing_optional_remark_and_string_pagination_match_core_fixtures(gap, monkeypatch):
    args, _, rows = gap
    rows[0].pop('rm')

    async def fetch(**request):
        return {'status': '000', 'list': rows, 'total_count': '1', 'page_no': '1', 'page_count': '100'}

    monkeypatch.setattr(receipts.DartClient(), 'fetch_disclosure_list', fetch)
    assert receipts.prepare(*args)['captured'] == 1
    assert receipts.supplement(*args, BEFORE, [])[0]['remark'] == ''


@pytest.mark.parametrize('late', [True, False])
def test_missed_deadline_or_incomplete_page_cannot_be_used(gap, monkeypatch, late):
    args, _, rows = gap

    async def fetch(**request):
        if late:
            monkeypatch.setattr(receipts.access, 'now', lambda: BEFORE)
        return {'status': '000', 'list': rows, 'total_count': '1' if late else '101',
                'page_no': '1', 'page_count': '100'}

    monkeypatch.setattr(receipts.DartClient(), 'fetch_disclosure_list', fetch)
    assert receipts.prepare(*args)['captured'] == 0
    assert receipts.supplement(*args, BEFORE, []) == []


def test_late_issuer_timeout_does_not_erase_a_verified_mapping(gap, monkeypatch):
    args, calls, _ = gap
    client = receipts.DartClient()
    original = client.fetch_disclosure_list
    originals = dict(receipts._documents(args[1], DAY, BEFORE))
    other = dict(originals[ID], corp_code='12345679', receipt_no='20261224000002')
    monkeypatch.setattr(receipts, '_documents', lambda *a: {ID: originals[ID], other['receipt_no']: other})

    async def fetch(**kwargs):
        if kwargs['corp_code'] == CORP:
            return await original(**kwargs)
        calls.append(kwargs)
        raise TimeoutError

    monkeypatch.setattr(client, 'fetch_disclosure_list', fetch)
    assert receipts.prepare(*args) == {'status': 'partial', 'captured': 1}
    assert receipts.prepare(*args)['status'] == 'already_attempted'
    assert len(calls) == 2
    assert [r['rcept_no'] for r in receipts.supplement(*args, BEFORE, [])] == [ID]


def test_an_oversized_document_set_never_exceeds_issuer_budget(gap, monkeypatch):
    args, calls, _ = gap
    many = {f'20261224{i:06}': {'corp_code': f'{i:08}'} for i in range(21)}
    monkeypatch.setattr(receipts, '_documents', lambda *a: many)
    assert receipts.prepare(*args) == {'status': 'invalid_document_batch'}
    assert not calls
