import asyncio
import logging
from datetime import timedelta
from unittest.mock import AsyncMock

import httpx
import pytest

from app.agent_cli.shadow import digest, publish
from app.analytics import short_events
from app.internal import stock_candidates as job
from tests.test_event_intents import stock_case
from tests.test_short_thesis import EVENT


@pytest.fixture
def observed(tmp_path, monkeypatch):
    tmp_path.chmod(0o700)
    cases = {strategy: stock_case(strategy) for strategy in ('short', 'signal')}
    case = cases['short']
    stamp = [case['now']]
    monkeypatch.setattr(job.access, 'now', lambda: stamp[0])
    symbol = case['symbol']
    original = {**EVENT, 'receipt_no': '20261230000001'}
    panel = {
        'session': '2027-01-04', 'source_day': '2026-12-30', 'sample': [symbol],
        'cutoff': case['review']['cutoff'], 'frozen_at': case['review']['cutoff'],
        'symbols': {symbol: [original]}, 'news': {}, 'coverage': {'sample_size': 1},
    }
    publish(tmp_path / '2027-01-04-panel.json', {'panel': panel, 'digest': digest(panel)})
    watch = {**case['watch'], 'panel_digest': digest(panel)}
    for strategy, item in cases.items():
        item['review']['frozen_digest'] = digest(panel)
        watch[strategy] = [{**item['watch'][strategy][0], 'review_digest': digest(item['review'])}]
    watch['digest'] = digest({k: v for k, v in watch.items() if k != 'digest'})
    publish(tmp_path / '2027-01-04-watch.json', watch)
    monkeypatch.setattr(short_events, 'verified_review',
                        lambda root, panel, code, strategy, now, **kwargs: cases[strategy]['review'])
    monkeypatch.setattr(job, 'load_stock_bars', lambda **kwargs: case['bars'])
    page = {
        'status': '000', 'page_no': 1, 'page_count': 100, 'total_count': 1, 'total_page': 1,
        'list': [{'corp_code': original['corp_code'], 'report_nm': original['title'], 'stock_code': symbol,
                  'corp_cls': 'Y', 'rcept_no': original['receipt_no'], 'rcept_dt': '20261230',
                  'corp_name': '삼성전자', 'rm': ''}],
    }
    calls = []

    async def page_for(request):
        calls.append(request)
        return httpx.Response(200, json=page)

    monkeypatch.setattr(job.httpx, 'AsyncHTTPTransport', lambda **kwargs: httpx.MockTransport(page_for))
    monkeypatch.setattr(job.settings, 'dart_api_key', 'private-fixture')
    monkeypatch.setattr(job.settings, 'dart_base_url', 'https://opendart.fss.or.kr/api')
    snapshot = AsyncMock(return_value={'book': case['book'], 'limits': case['limits']})
    return tmp_path, calls, page, snapshot, stamp


async def collect(observed):
    root, _, _, snapshot, _ = observed
    return [row async for row in job.collect_stock_intents(root, snapshot=snapshot)]


def test_jan4_uses_one_uncorrected_full_report_page_then_rechecks_each_lane(observed, caplog):
    _, calls, _, snapshot, _ = observed
    caplog.set_level(logging.INFO)
    rows = asyncio.run(collect(observed))
    assert [(r['strategy'], r['status']) for r in rows] == [('short', 'candidate'), ('signal', 'candidate')]
    assert all(r['executable'] is False and r['amendment_checked_at'] for r in rows)
    assert [c.kwargs for c in snapshot.await_args_list] == [
        {'strategy': lane, 'symbol': '005930'} for lane in ('short', 'signal')
    ]
    assert len(calls) == 1
    url = calls[0].url
    assert url.host == 'opendart.fss.or.kr' and url.path == '/api/list.json'
    assert url.params['corp_code'] == EVENT['corp_code']
    assert url.params['bgn_de'] == '20261230' and url.params['end_de'] == '20270104'
    assert url.params['last_reprt_at'] == 'N'
    assert 'private-fixture' not in str(rows) + caplog.text


@pytest.mark.parametrize('bad', ['amended', 'withdrawn', 'missing_remark', 'truncated', 'issuer', 'new_report',
                                  'wrong_date', 'unknown', 'unavailable'])
def test_missing_or_contradictory_amendment_evidence_prevents_snapshots(observed, bad):
    _, _, page, snapshot, _ = observed
    row = page['list'][0]
    if bad == 'amended':
        row['rm'] = '정'
    elif bad == 'withdrawn':
        row['rm'] = '철'
    elif bad == 'missing_remark':
        del row['rm']
    elif bad == 'truncated':
        page['total_page'] = 2
    elif bad == 'issuer':
        row['stock_code'] = '000660'
    elif bad == 'new_report':
        page['list'].append({**row, 'rcept_no': '20270104000001', 'rcept_dt': '20270104',
                             'report_nm': '[기재정정]단일판매ㆍ공급계약체결'})
        page['total_count'] = 2
    elif bad == 'wrong_date':
        row['rcept_dt'] = '20270104'
    elif bad == 'unknown':
        page['status'] = '013'
    else:
        del page['list']
    result = asyncio.run(collect(observed))
    assert len(result) == 2 and all(row['status'] == 'blocked' and row['quantity'] == 0 for row in result)
    assert all(row['reason'].startswith('amendment') for row in result)
    snapshot.assert_not_awaited()


def test_lost_snapshot_is_isolated_and_error_is_redacted(observed):
    _, _, _, snapshot, _ = observed
    snapshot.side_effect = [RuntimeError('account details'), snapshot.return_value]
    rows = asyncio.run(collect(observed))
    assert rows[0]['reason'] == 'snapshot_unavailable' and 'account details' not in str(rows)
    assert rows[1]['status'] == 'candidate'


def test_consumer_delay_does_not_reuse_expired_amendment_check(observed):
    root, calls, _, snapshot, stamp = observed

    async def run():
        records = job.collect_stock_intents(root, snapshot=snapshot)
        first = await anext(records)
        stamp[0] += timedelta(seconds=3)
        second = await anext(records)
        await records.aclose()
        return first, second

    first, second = asyncio.run(run())
    assert first['status'] == 'candidate' and second['reason'] == 'stale_amendment_check'
    assert len(calls) == snapshot.await_count == 1


def test_no_disclosure_call_before_delayed_open_or_after_review_window(observed):
    _, calls, _, snapshot, stamp = observed
    stamp[0] -= timedelta(hours=1)
    assert asyncio.run(collect(observed))[0]['reason'] == 'outside_slot'
    stamp[0] += timedelta(hours=1, minutes=7)
    assert asyncio.run(collect(observed))[0]['reason'] == 'outside_slot'
    assert not calls
    snapshot.assert_not_awaited()


def test_unverified_watch_or_missing_bars_never_requests_disclosures(observed, monkeypatch):
    root, calls, _, snapshot, _ = observed

    def no_history(**kw):
        raise RuntimeError('private exception')

    monkeypatch.setattr(job, 'load_stock_bars', no_history)
    rows = asyncio.run(collect(observed))
    assert len(rows) == 2 and all(row['reason'] == 'history_unavailable' for row in rows)
    (root / '2027-01-04-watch.json').write_bytes(b'{}')
    assert asyncio.run(collect(observed))[0]['reason'] == 'unverified_watch'
    assert not calls
    snapshot.assert_not_awaited()


def test_timeout_or_refusal_never_leaks_private_provider_errors(observed, monkeypatch, caplog):
    async def unavailable(request):
        raise TimeoutError('private-fixture')

    monkeypatch.setattr(job.httpx, 'AsyncHTTPTransport', lambda **kw: httpx.MockTransport(unavailable))
    result = asyncio.run(collect(observed))
    assert all(item['reason'] == 'amendment_check_unavailable' for item in result)
    assert 'private-fixture' not in str(result) + caplog.text


def test_missing_bars_skip_upstream_even_if_database_read_succeeded(observed, monkeypatch):
    monkeypatch.setattr(job, 'load_stock_bars', lambda **kw: [])
    rows = asyncio.run(collect(observed))
    assert all(item['reason'] == 'history_unavailable' for item in rows)
    assert not observed[1]
    observed[3].assert_not_awaited()


def test_rejects_a_nonofficial_provider_before_sending_any_credentials(observed, monkeypatch):
    monkeypatch.setattr(job.settings, 'dart_base_url', 'https://another.invalid')
    rows = asyncio.run(collect(observed))
    assert all(item['reason'] == 'amendment_check_unavailable' for item in rows)
    assert not observed[1]


def test_provider_quota_refusal_is_not_a_clear_result(observed):
    observed[2]['status'] = '020'
    rows = asyncio.run(collect(observed))
    assert all(row['reason'] == 'amendment_provider_refused' for row in rows)
    observed[3].assert_not_awaited()


def test_no_snapshot_when_watch_has_only_receipt_or_no_long_view(observed):
    from app.agent_cli.runner import strict_json

    path = observed[0] / '2027-01-04-watch.json'
    watch = strict_json(path.read_bytes())
    watch['short'][0]['status'] = 'observation_only'
    watch['signal'][0]['status'] = 'no_long_view'
    del watch['digest']
    path.unlink()
    publish(path, {**watch, 'digest': digest(watch)})
    rows = asyncio.run(collect(observed))
    assert len(rows) == 2 and all(row['reason'] == 'no_observed_long_view' for row in rows)
    assert not observed[1]
    observed[3].assert_not_awaited()
