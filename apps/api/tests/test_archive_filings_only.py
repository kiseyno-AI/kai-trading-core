import json
from datetime import datetime, timedelta
from io import BytesIO
from zipfile import ZipFile

import pytest

from app.krx_archive import daily
from app.krx_archive.access import KST

NOW = datetime(2026, 12, 28, 22, 10, tzinfo=KST)
DAY = '2026-12-28'


@pytest.fixture
def archive(tmp_path, monkeypatch):
    live = tmp_path / 'current.json'
    run = {'market_date': DAY, 'status': 'partial', 'completed_at': NOW.isoformat(),
               'stages': [{'stage_id': 'next_open_execution_plan', 'status': 'blocked'}]}
    live.write_text(json.dumps({'schema_version': 'daily_pipeline_live_v1', 'generated_at': NOW.isoformat(),
                                    'runs': [run], 'collections': [], 'active': False, 'active_run': None}))
    root = tmp_path / 'archive'
    root.mkdir(mode=0o700)
    args = ['--live', str(live), '--archive', str(root)]
    calls = []

    def fetch(self, group, url, params=None):
        self.guard(group)
        calls.append(group)
        if group == 'dart':
            return b''
        assert group == 'documents'
        raw = BytesIO()
        with ZipFile(raw, 'w') as zipped:
            zipped.writestr(params['rcept_no'] + '.xml', '<DOCUMENT>회사 공시</DOCUMENT>')
        return raw.getvalue()

    def dart(directory, day, get):
        get('https://dart.fss.or.kr/dsac001/search.ax')
        events = [{'receipt_no': f'20261228{n:06}', 'corp_code': '00126380', 'report_name': '단일판매ㆍ공급계약체결',
                       'displayed_minute_kst': DAY + 'T16:09+09:00'} for n in range(1, 26)]
        (directory / 'clock.json').write_text(json.dumps({'clocks': events, 'spac_receipts': ['20261228000026']}))
        return {'clocks': len(events)}

    monkeypatch.setattr(daily.Requests, '_fetch', fetch)
    monkeypatch.setattr(daily, 'collect_dart', dart)
    monkeypatch.setattr(daily.access, 'now', lambda: NOW)
    monkeypatch.setattr(daily, 'sleep', lambda _: None)
    monkeypatch.setenv('DART_API_KEY', 'fixture-secret')
    return live, root, args, calls


def test_only_disclosures_after_blocked_plan_with_shared_budget_and_no_replay(archive, capsys):
    _, root, args, calls = archive
    assert daily.main(args) == 0 and not calls
    for _ in range(2):
        assert daily.main([*args, '--filings-only']) == 0
        result = json.loads(capsys.readouterr().out)
        assert result['scope'] == 'filings_only' and result['status'] == 'completed'
    assert calls == ['dart'] + ['documents'] * 20
    assert len(list((root / DAY).glob('material-*/document.json'))) == 20
    assert not (root / DAY / 'documents-20261228000026').exists()
    assert json.loads((root / DAY / 'status.json').read_bytes())['status'] == 'partial'
    assert json.loads((root / f'budget-{DAY}.json').read_bytes())['documents'] == 20


@pytest.mark.parametrize('blocked', ['active', 'stale', 'market_hours', 'completed_plan', 'no_plan', 'aborted'])
def test_disclosures_only_still_requires_idle_recent_failed_plan(archive, monkeypatch, blocked):
    live, root, args, calls = archive
    state = json.loads(live.read_bytes())
    run = state['runs'][0]
    if blocked == 'active':
        state['active'] = True
    elif blocked == 'stale':
        state['generated_at'] = (NOW - timedelta(hours=73)).isoformat()
    elif blocked == 'market_hours':
        monkeypatch.setattr(daily.access, 'now', lambda: NOW + timedelta(hours=9))
    elif blocked == 'completed_plan':
        run['stages'][0]['status'] = 'completed'
    elif blocked == 'no_plan':
        run['stages'] = []
    else:
        run['status'] = 'interrupted'
    live.write_text(json.dumps(state))
    assert daily.main([*args, '--filings-only']) == 0
    assert not calls and not (root / DAY).exists()


def test_scoped_status_and_legacy_retry_debt_survive_paused_provider(archive, capsys):
    _, root, args, calls = archive
    folder = root / DAY
    folder.mkdir()
    journal = folder / 'status.json'
    past = {'status': 'partial', 'session': DAY, 'pending': ['fsc-sample'], 'completed': 8,
            'failures': {'kis-opinion-005930': {'attempts': 3}}, 'paused': {'documents': NOW.timestamp() + 30}}
    journal.write_text(json.dumps(past))
    assert daily.main([*args, '--filings-only']) == 0
    scoped = json.loads(capsys.readouterr().out)
    assert scoped['status'] == 'waiting' and not scoped['failures']
    assert calls == ['dart'] and json.loads(journal.read_bytes()) == past


def test_fallback_failure_and_backoff_do_not_reset_other_jobs_or_normal_retries(archive, monkeypatch):
    live, root, args, calls = archive
    folder = root / DAY
    folder.mkdir()
    journal = folder / 'status.json'
    journal.write_text(json.dumps({'status': 'partial', 'pending': ['industry'],
                                   'failures': {'kis-mergers': {'attempts': 3}}}))
    monkeypatch.setitem(daily.LIMITS, 'dart', 0)
    for _ in range(2):
        assert daily.main([*args, '--filings-only']) == 1
    state = json.loads(journal.read_bytes())
    assert state['failures']['dart']['attempts'] == 1 and state['pending'] == ['industry']
    assert not calls and state['failures']['kis-mergers']['attempts'] == 3
    recovered = json.loads(live.read_bytes())
    recovered['runs'][0]['stages'][0]['status'] = 'completed'
    live.write_text(json.dumps(recovered))
    result = daily.run(live, root, {'dart': pytest.fail, 'kis-mergers': pytest.fail})
    assert result['failures'] == state['failures']


def test_mid_request_activity_during_rate_limit_wait_stops_before_transport(archive, monkeypatch, capsys):
    live, _, args, calls = archive
    monkeypatch.setattr(daily, 'sleep', lambda _: live.write_text('{}'))
    assert daily.main([*args, '--filings-only']) == 0
    assert not calls and json.loads(capsys.readouterr().out)['status'] == 'deferred'


def test_missing_clock_under_cached_receipt_is_not_a_success(archive):
    _, root, args, calls = archive
    folder = root / DAY / 'dart'
    folder.mkdir(parents=True)
    (folder / 'receipt.json').write_text(json.dumps({'session': DAY, 'clocks': 3}))
    assert daily.main([*args, '--filings-only']) == 1 and not calls
    assert 'material-index' in json.loads((folder.parent / 'status.json').read_bytes())['failures']


def test_failed_run_receipts_survive_normal_resume(archive):
    live, root, args, calls = archive
    state = json.loads(live.read_bytes())
    run = state['runs'][0]
    run['status'] = 'failed'
    run['stages'][0]['status'] = 'failed'
    live.write_text(json.dumps(state))
    assert daily.main([*args, '--filings-only']) == 0
    assert calls == ['dart'] + ['documents'] * 20
    run['status'] = run['stages'][0]['status'] = 'completed'
    live.write_text(json.dumps(state))
    jobs = {p.name: pytest.fail for p in (root / DAY).iterdir() if p.is_dir()}
    result = daily.run(live, root, jobs)
    assert result['status'] == 'completed' and result['completed'] == 21
    assert 'scope' not in json.loads((root / DAY / 'status.json').read_bytes())


def test_missing_document_credentials_never_claim_completed_fallback(archive, monkeypatch):
    _, root, args, calls = archive
    monkeypatch.delenv('DART_API_KEY')
    with pytest.raises(ValueError, match='document access'):
        daily.main([*args, '--filings-only'])
    assert not calls and not (root / DAY).exists()


def test_explicit_fallback_never_downgrades_a_completed_archive(archive, capsys):
    _, root, args, calls = archive
    folder = root / DAY
    folder.mkdir()
    journal = folder / 'status.json'
    original = json.dumps({'status': 'completed', 'session': DAY, 'completed': 10}).encode()
    journal.write_bytes(original)
    assert daily.main([*args, '--filings-only']) == 0
    assert json.loads(capsys.readouterr().out)['status'] == 'full_archive_exists'
    assert journal.read_bytes() == original and calls == []


def test_scheduled_fallback_ignores_broker_inputs_only_for_blocked_plan(archive, capsys):
    live, root, args, calls = archive
    configured = [*args, '--allow-filings-fallback', '--symbols', str(root / 'unused')]
    assert daily.main(configured) == 0
    assert json.loads(capsys.readouterr().out)['scope'] == 'filings_only'
    assert calls == ['dart'] + ['documents'] * 20
    state = json.loads(live.read_bytes())
    state['runs'][0]['stages'][0]['status'] = 'completed'
    live.write_text(json.dumps(state))
    with pytest.raises(FileNotFoundError):
        daily.main(configured)
