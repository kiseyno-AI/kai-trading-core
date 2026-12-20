import json
from datetime import datetime, timedelta
from unittest.mock import Mock

import pytest

from app.krx_archive import daily
from app.krx_archive.access import KST


@pytest.fixture
def session(tmp_path, monkeypatch):
    now = datetime(2026, 12, 19, 1, 0, tzinfo=KST)
    monkeypatch.setattr(daily.access, 'now', lambda: now)
    path = tmp_path / 'current.json'
    run = {'run_id': 751, 'market_date': '2026-12-18', 'status': 'partial', 'completed_at': now.isoformat(),
               'stages': [{'stage_id': 'signal_decider', 'status': 'completed'},
                       {'stage_id': 'next_open_execution_plan', 'status': 'completed'}]}
    path.write_text(json.dumps({'schema_version': 'daily_pipeline_live_v1', 'generated_at': now.isoformat(),
                                    'runs': [run], 'collections': [], 'active': False, 'active_run': None}))
    archive = tmp_path / 'archive'
    archive.mkdir(mode=0o700)
    return path, archive, now


def test_terminal_recovery_uses_trading_date_and_never_replays_success(session):
    live, root, _ = session
    collect = Mock(return_value={'observations': 3})
    for _ in range(2):
        daily.run(live, root, {'sample': collect})
    collect.assert_called_once()
    assert collect.call_args.args[1].isoformat() == '2026-12-18'
    assert json.loads((root / '2026-12-18/sample/receipt.json').read_text())['observations'] == 3


@pytest.mark.parametrize('change', ['active', 'busy_hours', 'stale', 'missing_plan', 'failed', 'bad_date'])
def test_no_outbound_work_without_closed_session(session, change, monkeypatch):
    live, root, now = session
    state = json.loads(live.read_text())
    if change == 'busy_hours':
        monday = now + timedelta(days=2, hours=8)
        monkeypatch.setattr(daily.access, 'now', lambda: monday)
        state['generated_at'] = monday.isoformat()
    if change == 'active':
        state['active'] = True
    if change == 'stale':
        state['generated_at'] = (now - timedelta(hours=73)).isoformat()
    if change == 'missing_plan':
        state['runs'][0]['stages'].pop()
    if change == 'failed':
        state['runs'][0]['status'] = 'failed'
    if change == 'bad_date':
        state['runs'][0]['market_date'] = 'tomorrow'
    live.write_text(json.dumps(state))
    collect = Mock()
    assert daily.run(live, root, {'a': collect})['status'] == 'waiting'
    collect.assert_not_called()


def test_only_failed_job_retries_after_cooldown_and_no_error_text_leaks(session, monkeypatch):
    live, root, now = session
    failing = Mock(side_effect=[ValueError('sensitive url'), {'items': 3}])
    ok = Mock(return_value={'items': 1})
    jobs = {'bad': failing, 'ok': ok}
    for _ in range(2):
        result = daily.run(live, root, jobs)
        assert result['status'] == 'partial' and 'sensitive' not in str(result)
    failing.assert_called_once()
    monkeypatch.setattr(daily.access, 'now', lambda: now + timedelta(minutes=31))
    assert daily.run(live, root, jobs)['status'] == 'completed'
    assert failing.call_count == 2
    ok.assert_called_once()


def test_new_pipeline_during_batch_stops_following_requests(session):
    live, root, _ = session
    def busy(directory, day):
        live.write_text('{}')
        return {}
    after = Mock()
    assert daily.run(live, root, {'a': busy, 'b': after})['status'] == 'deferred'
    after.assert_not_called()


def test_outbound_budget_survives_restart_and_rechecks_core(session, monkeypatch):
    live, root, now = session
    day = now.date() - timedelta(days=1)
    monkeypatch.setattr(daily, 'sleep', lambda _: None)
    monkeypatch.setitem(daily.LIMITS, 'kis', 1)
    daily.Requests(live, root, day).guard('kis')
    with pytest.raises(RuntimeError):
        daily.Requests(live, root, day).guard('kis')
    live.write_text('{}')
    with pytest.raises(daily.Deferred):
        daily.Requests(live, root, day).guard('kind')


def test_untrusted_host_is_refused_before_sending(session):
    live, root, now = session
    with pytest.raises(ValueError):
        daily.Requests(live, root, now.date()).get('https://dart.fss.or.kr@bad.example/x')


def test_cli_separates_estimates_and_mergers_and_runs_industry_once_a_week(session, monkeypatch):
    live, root, now = session
    day = now.date() - timedelta(days=1)
    symbols = root / 'symbols.txt'
    symbols.write_text('005930\n000660\n')
    weekly = root / '2026-12-16/industry'
    weekly.mkdir(parents=True)
    (weekly / 'receipt.json').write_text('{}')
    config = root / 'private.env'
    config.write_text('')
    config.chmod(0o600)
    kind = Mock(return_value={'actions': 5})
    dart = Mock(return_value={'clocks': 11})
    broker = Mock(return_value={'opinions': 3})
    monkeypatch.setattr(daily, 'collect_kind', kind)
    monkeypatch.setattr(daily, 'collect_dart', dart)
    monkeypatch.setattr(daily, 'collect_industry', Mock(side_effect=AssertionError))
    monkeypatch.setattr(daily, 'collect_mergers', Mock(return_value={'schedules': 1}))
    monkeypatch.setattr(daily, 'collect_opinions', broker)
    monkeypatch.setattr(daily, 'collect_estimate', Mock(return_value={}))
    args = ['--live', str(live), '--archive', str(root), '--symbols', str(symbols), '--credentials', str(config)]
    assert daily.main(args) == 0
    assert daily.main(args) == 0
    assert sorted(c.kwargs['symbol'] for c in broker.call_args_list) == ['000660', '005930']
    assert {c.args[1] for c in broker.call_args_list} == {day}
    kind.assert_called_once()
    dart.assert_called_once()
    daily.collect_industry.assert_not_called()


def test_repair_cannot_hide_newer_completed_session_or_resurrect_an_older_plan(session):
    live, root, _ = session
    state = json.loads(live.read_bytes())
    latest = state['runs'][0]
    repair = dict(latest, market_date='2026-12-17', stages=[])
    state['runs'].insert(0, repair)
    live.write_text(json.dumps(state))
    assert daily.run(live, root, {})['session'] == '2026-12-18'
    repair['stages'] = [dict(latest['stages'][-1])]
    latest['status'] = 'failed'
    live.write_text(json.dumps(state))
    assert daily.run(live, root, {})['status'] == 'waiting'


def test_slot_contention_recovers_while_actual_denial_stays_paused(session, monkeypatch):
    live, root, now = session
    busy = RuntimeError('local contention')
    busy.retryable = True
    slot = Mock(side_effect=[busy, {}])
    denied = Mock(side_effect=RuntimeError('refused'))
    sibling = Mock(return_value={})
    jobs = {'kis-1': slot, 'kis-2': sibling, 'documents-1': denied}
    assert daily.run(live, root, jobs)['status'] == 'partial'
    sibling.assert_not_called()
    monkeypatch.setattr(daily.access, 'now', lambda: now + timedelta(minutes=31))
    daily.run(live, root, jobs)
    assert slot.call_count == 2
    sibling.assert_called_once()
    denied.assert_called_once()


def test_partial_weekly_vintage_is_kept_for_retry_not_published_as_complete(session, monkeypatch):
    live, root, now = session
    job = Mock(side_effect=[{'incomplete': True, 'rows': 1}, {'rows': 2}])
    assert daily.run(live, root, {'industry': job})['status'] == 'partial'
    folder = root / '2026-12-18'
    assert not (folder / 'industry').exists()
    assert (folder / 'industry-partial-1/receipt.json').is_file()
    monkeypatch.setattr(daily.access, 'now', lambda: now + timedelta(minutes=31))
    assert daily.run(live, root, {'industry': job})['status'] == 'completed'
    assert json.loads((folder / 'industry/receipt.json').read_bytes())['rows'] == 2


def test_verified_spac_number_gets_independent_receipt_without_raw_url(session, monkeypatch):
    live, root, _ = session
    monkeypatch.setenv('DART_API_KEY', 'private-token')
    def disclosure(directory, day, get):
        (directory / 'clock.json').write_text('{"spac_receipts":["20261218000001"]}')
        return {'pages': 2}
    monkeypatch.setattr(daily, 'collect_kind', Mock(return_value={}))
    monkeypatch.setattr(daily, 'collect_dart', disclosure)
    monkeypatch.setattr(daily, 'collect_industry', Mock(return_value={}))
    fetch = Mock(return_value=b'PK...private archive...')
    monkeypatch.setattr(daily.Requests, '_fetch', fetch)
    rows = Mock(return_value=[{'status': 'unconfirmed'}])
    monkeypatch.setattr(daily, 'distribution_rows', rows)
    args = ['--live', str(live), '--archive', str(root)]
    assert daily.main(args) == daily.main(args) == 0
    rows.assert_called_once_with(fetch.return_value, receipt_no='20261218000001')
    fetch.assert_called_once()
    assert 'private-token' not in ''.join(p.read_text() for p in root.rglob('*.json'))


def test_fresh_reviewed_annual_panel_only_with_observation_time(session, monkeypatch):
    live, root, now = session
    monkeypatch.setattr(daily, 'collect_kind', Mock(return_value={}))
    monkeypatch.setattr(daily, 'collect_dart', Mock(return_value={}))
    monkeypatch.setattr(daily, 'collect_industry', Mock(return_value={}))
    folder = root / 'incoming'
    folder.mkdir()
    raw = ('broker,reference,published_on,seen_at,symbol,corp_code,period_end,scope,metric,amount_krw\n'
           'a,https://a.example/1,2026-12-17,2026-12-18T19:00+09:00,005930,00126380,2027-12-31,CFS,revenue,100\n'
           'b,https://b.example/1,2026-12-16,2026-12-18T19:30+09:00,005930,00126380,2027-12-31,CFS,revenue,120\n')
    args = ['--live', str(live), '--archive', str(root)]
    (folder / '2026-12-17.csv').write_text(raw)
    output = root / '2026-12-18/panel/consensus.csv'
    assert daily.main(args) == 0 and not output.exists()
    (folder / '2026-12-18.csv').write_text(raw)
    assert daily.main(args) == 0
    assert f',110,KRW,{now.isoformat()},sample-median:a+b' in output.read_text()
    daily.collect_dart.assert_called_once()


@pytest.mark.parametrize('raw', ['bad json', '{"spac_receipts": ["../wrong"]}', '{"spac_receipts":null}'])
def test_invalid_cached_clock_does_not_suppress_other_sources(session, monkeypatch, raw):
    live, root, _ = session
    clock = root / '2026-12-18/dart'
    clock.mkdir(parents=True)
    (clock / 'receipt.json').write_text('{"pages": 1}')
    (clock / 'clock.json').write_text(raw)
    monkeypatch.setattr(daily, 'collect_kind', Mock(return_value={}))
    monkeypatch.setattr(daily, 'collect_industry', Mock(return_value={}))
    assert daily.main(['--live', str(live), '--archive', str(root)]) == 1
    assert 'documents-index' in json.loads((clock.parent / 'status.json').read_bytes())['failures']
    daily.collect_industry.assert_called_once()


def test_optional_delayed_fsc_snapshot_is_additive_and_does_not_replay_saved_providers(session, monkeypatch):
    live, root, _ = session
    old = Mock(return_value={'ok': True})
    for job in ('collect_kind', 'collect_dart', 'collect_industry'):
        monkeypatch.setattr(daily, job, old)
    args = ['--live', str(live), '--archive', str(root)]
    assert daily.main(args) == 0 and old.call_count == 3
    credentials = root / 'fsc.env'
    credentials.write_text('FSC_SERVICE_KEY=mock-portal-key')
    credentials.chmod(0o600)
    args.extend(['--fsc-credentials', str(credentials)])
    fetch = Mock(return_value=json.dumps({'response': {
        'header': {'resultCode': '00'}, 'body': {'items': '', 'totalCount': 0, 'pageNo': 1, 'numOfRows': 10000}
    }}).encode())
    monkeypatch.setattr(daily.Requests, '_fetch', fetch)
    assert daily.main(args) == 1
    assert daily.main(args) == 1
    assert old.call_count == 3 and fetch.call_count == 6
    assert all(c.args[0] == 'fsc' and c.args[2]['basDt'] == '20261217' for c in fetch.call_args_list)
    status = json.loads((root / '2026-12-18/status.json').read_bytes())
    assert status['completed'] == 3
    assert set(status['pending']) == {'fsc-issues', 'fsc-rights', 'fsc-release'}
    assert set(status['failures']) == {'fsc-basic', 'fsc-stat', 'fsc-etf'}
    assert not any(b'mock-portal-key' in p.read_bytes() for p in root.rglob('*.json'))


@pytest.mark.parametrize('second_count', [0, 1])
def test_empty_schedule_rechecks_once_without_delaying_other_feeds(session, monkeypatch, second_count):
    live, root, now = session
    path = root / '2026-12-18/fsc-rights/receipt.json'
    fetch = Mock(side_effect=[{'rows': 0, 'confirm_empty': True},
                              {'rows': second_count, 'confirm_empty': not second_count}])
    ready = Mock(return_value={'ok': True})
    jobs = {'fsc-rights': fetch, 'fsc-basic': ready}
    for minutes in (0, 15):
        monkeypatch.setattr(daily.access, 'now', lambda minutes=minutes: now + timedelta(minutes=minutes))
        result = daily.run(live, root, jobs)
        assert result['status'] == 'waiting' and result['failures'] == {}
        assert not path.exists()
    assert fetch.call_count == 1 and ready.call_count == 1
    monkeypatch.setattr(daily.access, 'now', lambda: now + timedelta(minutes=31))
    for _ in range(2):
        assert daily.run(live, root, jobs)['status'] == 'completed'
    assert json.loads(path.read_bytes())['rows'] == second_count
    assert fetch.call_count == 2 and ready.call_count == 1
