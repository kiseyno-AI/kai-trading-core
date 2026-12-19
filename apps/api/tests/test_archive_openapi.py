"""KRX archive CLI tests use a transport stub and never talk to the exchange."""

import json
from datetime import datetime, timedelta, timezone
from unittest.mock import Mock

import httpx
import pytest

from app.krx_archive import openapi


@pytest.fixture
def session(monkeypatch, tmp_path):
    archive = tmp_path / 'offline'
    archive.mkdir()
    monkeypatch.setenv('HOME', str(tmp_path))
    monkeypatch.setenv('KRX_OPEN_API_KEY', 'fake-key-for-transport-test')
    now = datetime(2020, 12, 19, 12, tzinfo=timezone(timedelta(hours=9)))
    monkeypatch.setattr(openapi.access, 'now', Mock(return_value=now))
    _access(tmp_path, list(openapi.PATHS))
    response = Mock(return_value=httpx.Response(200, json={'OutBlock_1': [_stock()]}))
    client = httpx.Client
    monkeypatch.setattr(openapi.httpx, 'Client', lambda **kw: client(
        transport=httpx.MockTransport(response), **kw,
    ))
    return archive, response


def _stock(**kwargs):
    return dict({
        'BAS_DD': '20201218', 'ISU_CD': '005930', 'ISU_NM': '삼성전자', 'MKT_NM': 'KOSPI',
        'TDD_CLSPRC': '70,000', 'TDD_OPNPRC': '71100', 'TDD_HGPRC': '72000',
        'TDD_LWPRC': '69000', 'ACC_TRDVOL': '300', 'ACC_TRDVAL': '21000000',
    }, **kwargs)


def _args(archive, market='kospi', day='2020-12-18'):
    return ['--archive', str(archive), '--market', market, '--date', day]


def _fetch(archive, market='kospi', day='2020-12-18'):
    return openapi.main([*_args(archive, market, day), '--fetch', '--idle-confirmed'])


def test_one_closed_day_is_explicit_and_cached_across_invocations(session, capsys):
    path, send = session
    assert openapi.main(_args(path)) == 0
    send.assert_not_called()
    assert not list(path.iterdir())
    assert _fetch(path) == 0
    output = path / 'krx-openapi/2020-12-18/kospi.json'
    assert json.loads(output.read_text()) == {'OutBlock_1': [_stock()]}
    assert output.stat().st_mode & 0o077 == 0
    assert _fetch(path) == 0
    send.assert_called_once()
    request = send.call_args.args[0]
    assert str(request.url) == 'https://data-dbg.krx.co.kr/svc/apis/sto/stk_bydd_trd?basDd=20201218'
    assert request.headers['AUTH_KEY'] == 'fake-key-for-transport-test'
    assert 'fake-key-for-transport-test' not in str(capsys.readouterr())


@pytest.mark.parametrize(('market', 'path', 'fields'), [
    ('kosdaq', 'sto/ksq_bydd_trd', _stock(MKT_NM='KOSDAQ GLOBAL')),
    ('etf', 'etp/etf_bydd_trd', _stock(NAV='50000')),
    ('kospi-index', 'idx/kospi_dd_trd', dict(BAS_DD='20201218', IDX_NM='코스피', CLSPRC_IDX='2,901.77')),
    ('kosdaq-index', 'idx/kosdaq_dd_trd', dict(BAS_DD='20201218', IDX_NM='코스닥', CLSPRC_IDX='790.87')),
])
def test_market_specific_contracts(session, market, path, fields):
    archive, send = session
    send.return_value = httpx.Response(200, json={'OutBlock_1': [fields]})
    assert _fetch(archive, market) == 0
    assert send.call_args.args[0].url.path == f'/svc/apis/{path}'


def test_only_authorized_idle_prior_session_can_send(session, monkeypatch):
    path, send = session
    for day in ('2009-12-31', '2020-12-13', '2020-12-19', '2020-12-21'):
        assert _fetch(path, day=day) == 1
    assert openapi.main([*_args(path), '--fetch']) == 1
    weekend = openapi.access.now()
    for now in [weekend - timedelta(days=1), weekend.replace(hour=10), weekend.replace(hour=17)]:
        openapi.access.now.return_value = now
        assert _fetch(path, day='2020-12-17') == 1
    openapi.access.now.return_value = weekend
    monkeypatch.delenv('KRX_OPEN_API_KEY')
    assert _fetch(path) == 1
    send.assert_not_called()


def test_budget_survives_process_and_destination_changes(session, tmp_path):
    path, send = session
    second = tmp_path / 'another-volume'
    second.mkdir()
    assert _fetch(path) == 0
    assert _fetch(second) == 1
    openapi.access.now.return_value += timedelta(seconds=59)
    assert _fetch(second) == 1
    openapi.access.now.return_value += timedelta(seconds=1)
    assert _fetch(second) == 0
    ledger = tmp_path / '.local/state/kai-krx-openapi/budget.json'
    state = json.loads(ledger.read_bytes())
    assert state['count'] == 2
    ledger.write_text(json.dumps(dict(state, count=60)))
    openapi.access.now.return_value += timedelta(minutes=1)
    assert _fetch(path, day='2020-12-17') == 1
    assert send.call_count == 2


@pytest.mark.parametrize('status', [401, 403, 429])
def test_denial_stops_for_day_without_retry_or_logging_response(session, status, capsys):
    path, send = session
    send.return_value = httpx.Response(status, text='fake-key-for-transport-test')
    assert _fetch(path) == 1
    openapi.access.now.return_value += timedelta(hours=1)
    assert _fetch(path) == 1
    send.assert_called_once()
    assert not list(path.rglob('*.json'))
    assert 'fake-key-for-transport-test' not in str(capsys.readouterr())


@pytest.mark.parametrize('rows', [
    [], [_stock(), _stock()], [_stock(BAS_DD='20201217')], [_stock(MKT_NM='KOSDAQ')],
    [_stock(TDD_CLSPRC='inf')], [_stock(ISU_CD='../')], [_stock(echo='fake-key-for-transport-test')],
])
def test_bad_snapshot_never_becomes_a_cache_hit(session, rows):
    path, send = session
    send.return_value = httpx.Response(200, json={'OutBlock_1': rows})
    assert _fetch(path) == 1
    assert not list(path.rglob('*.json'))


def test_redirect_timeout_and_busy_writer_are_bounded(session, tmp_path):
    from app.internal.exact_repair_manifest import checkpoint_file_lock

    path, send = session
    ledger = tmp_path / '.local/state/kai-krx-openapi/budget.json'
    with checkpoint_file_lock(ledger):
        assert _fetch(path) == 1
    send.assert_not_called()
    send.return_value = httpx.Response(302, headers={'Location': 'https://somewhere.invalid'})
    assert _fetch(path) == 1
    send.assert_called_once()
    openapi.access.now.return_value += timedelta(minutes=2)
    send.side_effect = httpx.ReadTimeout('simulated')
    assert _fetch(path) == 1
    openapi.access.now.return_value += timedelta(minutes=2)
    assert _fetch(path) == 1
    assert json.loads(ledger.read_bytes())['count'] == send.call_count == 2
    assert not list(path.rglob('*.json'))


def test_import_keeps_index_identity_and_raw_market_rows_separate(session):
    import sqlite3

    from app.krx_archive.openapi_import import import_openapi

    root, send = session
    send.return_value = httpx.Response(200, json={'OutBlock_1': [
        _stock(LIST_SHRS='1,000', MKTCAP='70,000,000'),
        _stock(ISU_CD='000660', TDD_OPNPRC='-', ACC_TRDVOL='0', ACC_TRDVAL='0'),
    ]})
    assert _fetch(root) == 0
    openapi.access.now.return_value += timedelta(minutes=2)
    send.return_value = httpx.Response(200, json={'OutBlock_1': [{
        'BAS_DD': '20201218', 'IDX_NM': '코스피', 'IDX_CLSS': 'KOSPI',
        'OPNPRC_IDX': '2,900', 'HGPRC_IDX': '2903.50', 'LWPRC_IDX': '2890.12',
        'CLSPRC_IDX': '2,901.77', 'ACC_TRDVOL': '190000', 'ACC_TRDVAL': '18000000',
    }]})
    assert _fetch(root, market='kospi-index') == 0
    db = sqlite3.connect(':memory:')
    try:
        db.execute('BEGIN')
        assert import_openapi(db, root) == {'files': 2, 'rows': 3, 'usable': 2}
        assert db.in_transaction
        assert db.execute(
            'SELECT market,day,symbol,close,volume,turnover,listed_shares,market_cap,source,usable '
            'FROM openapi_bars ORDER BY market,symbol'
        ).fetchall() == [
            ('kospi', '2020-12-18', '000660', 70000, 0, 0, None, None, 'stk_bydd_trd', 0),
            ('kospi', '2020-12-18', '005930', 70000, 300, 21000000, 1000, 70000000, 'stk_bydd_trd', 1),
            ('kospi-index', '2020-12-18', '코스피', 2901.77, 190000, 18000000, None, None, 'kospi_dd_trd', 1),
        ]
        db.rollback()
        assert db.execute("SELECT count(*) FROM sqlite_master WHERE name='openapi_bars'").fetchone() == (0,)
        assert send.call_count == 2
    finally:
        db.close()


def test_import_rejects_path_substitution_and_corrupt_cache(session, tmp_path):
    import sqlite3

    from app.krx_archive.openapi_import import import_openapi

    root, send = session
    assert _fetch(root) == 0
    file = root / 'krx-openapi' / '2020-12-18' / 'kospi.json'
    file.write_text(json.dumps({'OutBlock_1': [_stock(BAS_DD='20201217')]}))
    assert _fetch(root) == 1
    db = sqlite3.connect(':memory:')
    try:
        with pytest.raises(ValueError):
            import_openapi(db, root)
        file.rename(tmp_path / 'elsewhere')
        file.symlink_to(tmp_path / 'elsewhere')
        with pytest.raises(ValueError):
            import_openapi(db, root)
        assert _fetch(root) == 1
        send.assert_called_once()
    finally:
        db.close()


def test_invalid_quota_fails_closed_without_deleting_state(session, tmp_path):
    path, send = session
    ledger = tmp_path / '.local/state/kai-krx-openapi/budget.json'
    ledger.parent.mkdir(parents=True)
    previous = '{"count":-10,"failures":0,"last":"2020-12-19T10:34:57+09:00"}'
    ledger.write_text(previous)
    assert _fetch(path) == 1
    assert ledger.read_text() == previous
    send.assert_not_called()


@pytest.mark.parametrize('status', [401, 403, 429])
def test_auth_requires_manual_resolution_and_rate_limit_expires_next_day(session, status):
    root, send = session
    send.return_value = httpx.Response(status)
    assert _fetch(root) == 1
    openapi.access.now.return_value += timedelta(minutes=2)
    assert _fetch(root, day='2020-12-17') == 1
    assert not (root / 'krx-openapi/2020-12-17').exists()
    assert openapi.main([*_args(root), '--fetch', '--idle-confirmed', '--auth-fixed']) == 1
    send.assert_called_once()
    send.return_value = httpx.Response(200, json={'OutBlock_1': [_stock()]})
    openapi.access.now.return_value += timedelta(days=1)
    if status in (401, 403):
        assert _fetch(root) == 1
        send.assert_called_once()
        assert openapi.main([*_args(root), '--fetch', '--idle-confirmed', '--auth-fixed']) == 0
    else:
        assert _fetch(root) == 0
    assert send.call_count == 2


def test_isolated_interpreter_import_has_no_trading_dependencies():
    import subprocess
    import sys
    from pathlib import Path
    subprocess.run([sys.executable, '-I', '-B', '-c', """
import sys
sys.path.insert(0,sys.argv[1])
from app.krx_archive import (openapi, history, flow, filings, risk, supplements, validation, gaps,
                             membership, index_closes, plan)
assert not any(name.startswith(('app.db', 'app.core.settings', 'app.brokers', 'app.agent_context',
                                'app.main', 'app.eod', 'app.execution')) for name in sys.modules)
""", str(Path(__file__).resolve().parents[1])], check=True)


def test_queue_resumes_one_at_a_time_and_keeps_the_same_meter(session, tmp_path, capsys):
    root, send = session
    plan = tmp_path / 'gaps.csv'
    plan.write_text('day,market,reason,expected_closes\n2020-12-18,kospi,extension,\n2020-12-17,kospi,extension,\n')
    args = ['--archive', str(root), '--plan', str(plan)]
    assert openapi.main(args) == 0
    assert '2020-12-18' in capsys.readouterr().out
    assert openapi.main(args + ['--fetch']) == 1
    send.assert_not_called()
    fetch = [*args, '--fetch', '--idle-confirmed']
    assert openapi.main(fetch) == 0
    assert openapi.main(fetch) == 1
    send.assert_called_once()
    openapi.access.now.return_value += timedelta(seconds=61)
    send.return_value = httpx.Response(200, json={'OutBlock_1': [_stock(BAS_DD='20201217')]})
    assert openapi.main(fetch) == 0
    assert openapi.main(fetch) == 0
    assert 'complete' in capsys.readouterr().out
    assert send.call_count == 2
    assert send.call_args.args[0].url.params['basDd'] == '20201217'


@pytest.mark.parametrize('bad', [
    '2020-12-12,kospi,extension', '2020-12-25,kospi,extension',
    '2020-12-18,../../etc,extension', '2020-12-18,kospi,extension',
    '2020-12-17,kospi,unknown',
])
def test_plan_fails_before_first_call_if_any_row_is_invalid(session, tmp_path, bad):
    root, send = session
    plan = tmp_path / 'invalid.csv'
    plan.write_text('day,market,reason,expected_closes\n2020-12-18,kospi,extension,\n' + bad + ',\n')
    assert openapi.main(['--archive', str(root), '--plan', str(plan), '--fetch', '--idle-confirmed']) == 1
    send.assert_not_called()


def test_existing_inconsistent_snapshot_never_triggers_another_request(session, tmp_path):
    root, send = session
    plan = tmp_path / 'gaps.csv'
    plan.write_text('day,market,reason,expected_closes\n2020-12-18,kospi,extension,\n2020-12-17,kospi,extension,\n')
    file = root / 'krx-openapi/2020-12-18/kospi.json'
    file.parent.mkdir(parents=True)
    file.write_text('{}')
    assert openapi.main(['--archive', str(root), '--plan', str(plan), '--fetch', '--idle-confirmed']) == 1
    send.assert_not_called()


def test_anchor_stops_a_mismatched_provider_series_without_overwriting_or_retrying(session, tmp_path):
    import csv
    root, send = session
    plan = tmp_path / 'etf.csv'
    with plan.open('w', newline='') as stream:
        writer = csv.writer(stream)
        writer.writerow(['day', 'market', 'reason', 'expected_closes'])
        writer.writerow(['2020-12-17', 'etf', 'overlap', '{"069500":71000}'])
        writer.writerow(['2020-12-18', 'etf', 'missing', ''])
    fetch = ['--archive', str(root), '--plan', str(plan), '--fetch', '--idle-confirmed']
    send.return_value = httpx.Response(200, json={'OutBlock_1': [
        _stock(BAS_DD='20201217', ISU_CD='069500', NAV='70000')]})
    assert openapi.main(fetch) == 1
    openapi.access.now.return_value += timedelta(minutes=2)
    assert openapi.main(fetch) == 1
    assert (root / 'krx-openapi/2020-12-17/etf.json').exists()
    send.assert_called_once()


def test_confirmed_anchor_is_not_reparsed_until_it_changes(session, tmp_path, monkeypatch):
    import csv
    root, send = session
    plan = tmp_path / 'etf.csv'
    with plan.open('w', newline='') as stream:
        writer = csv.writer(stream)
        writer.writerow(['day', 'market', 'reason', 'expected_closes'])
        writer.writerow(['2020-12-17', 'etf', 'overlap', '{"069500":70000}'])
        writer.writerow(['2020-12-18', 'etf', 'missing', ''])
    fetch = ['--archive', str(root), '--plan', str(plan), '--fetch', '--idle-confirmed']
    read = Mock(wraps=openapi.read_snapshot)
    monkeypatch.setattr(openapi, 'read_snapshot', read)
    send.return_value = httpx.Response(200, json={'OutBlock_1': [
        _stock(BAS_DD='20201217', ISU_CD='069500', NAV='70000')]})
    assert openapi.main(fetch) == 0
    openapi.access.now.return_value += timedelta(minutes=2)
    send.return_value = httpx.Response(200, json={'OutBlock_1': [_stock(ISU_CD='069500', NAV='70000')]})
    assert openapi.main(fetch) == 0
    assert openapi.main(fetch) == 0
    assert read.call_count == 1
    plan.write_text(plan.read_text().replace('70000', '71000'))
    assert openapi.main(fetch) == 1
    plan.write_text(plan.read_text().replace('71000', '70000'))
    (root / 'krx-openapi/2020-12-17/etf.json').write_text('{}')
    assert openapi.main(fetch) == 1
    assert send.call_count == 2


def _access(home, markets=('kospi',), until='2027-01-29', limit=60):
    file = home / '.config/kai-krx-openapi/access.json'
    file.parent.mkdir(parents=True, exist_ok=True)
    file.write_text(json.dumps(dict(approved_markets=markets, valid_until=until, daily_limit=limit)))
    file.chmod(0o600)
    return file


@pytest.mark.parametrize('case', ['missing', 'expired', 'different', 'unknown', 'world-readable',
                                  'limit', 'bad-date', 'symlink', 'unconfirmed'])
def test_no_access_does_not_spend_a_request(session, tmp_path, case):
    path, send = session
    file = _access(tmp_path)
    if case == 'missing':
        file.unlink()
    elif case == 'expired':
        _access(tmp_path, until='2020-12-18')
    elif case == 'different':
        _access(tmp_path, ['etf'])
    elif case == 'unknown':
        _access(tmp_path, ['kospi', 'invalid'])
    elif case == 'world-readable':
        file.chmod(0o644)
    elif case == 'limit':
        _access(tmp_path, limit=True)
    elif case == 'bad-date':
        _access(tmp_path, until='wrong')
    elif case == 'symlink':
        file.symlink_to(file.rename(tmp_path / 'elsewhere'))
    else:
        _access(tmp_path, [], None)
    assert openapi.main(_args(path)) == 0
    assert _fetch(path) == 1
    assert not (tmp_path / '.local/state/kai-krx-openapi/budget.json').exists()
    send.assert_not_called()


def test_status_is_local_and_all_services_share_the_lower_cap(session, tmp_path, capsys, monkeypatch):
    archive, send = session
    _access(tmp_path, ['kospi', 'etf'], limit=1)
    assert _fetch(archive) == 0
    openapi.access.now.return_value += timedelta(minutes=1)
    assert _fetch(archive, 'etf') == 1
    send.assert_called_once()
    capsys.readouterr()
    monkeypatch.delenv('KRX_OPEN_API_KEY')
    assert openapi.main(['--status']) == 0
    info = json.loads(capsys.readouterr().out)
    assert (info['official_daily_limit'], info['local_daily_limit'], info['used_today'],
            info['remaining_today']) == (10000, 1, 1, 0)
    assert 'daily limit' in info['blocks']
    assert info['approved_markets'] == ['etf', 'kospi']
    openapi.access.now.return_value += timedelta(days=1)
    assert openapi.main(['--status']) == 0
    assert json.loads(capsys.readouterr().out)['used_today'] == 0
    send.assert_called_once()


def test_sunset_blocks_new_and_cached_reads_and_imports_even_with_later_expiry(session, tmp_path):
    import sqlite3
    from contextlib import closing
    from app.krx_archive.openapi_import import import_openapi

    archive, send = session
    _access(tmp_path, until='2028-01-29')
    assert _fetch(archive) == 0
    openapi.access.now.return_value = openapi.access.now().replace(year=2027, month=1, day=29, hour=23, minute=59)
    assert openapi.main(_args(archive)) == 0
    openapi.access.now.return_value += timedelta(minutes=1)
    assert openapi.main(_args(archive)) == 1
    openapi.access.now.return_value += timedelta(hours=12)
    assert _fetch(archive, day='2020-12-17') == 1
    with closing(sqlite3.connect(':memory:')) as db, pytest.raises(ValueError, match='service ended'):
        import_openapi(db, archive)
    send.assert_called_once()


def test_completed_queue_records_preexisting_snapshots_only_on_explicit_run(session, tmp_path, monkeypatch):
    archive, send = session
    assert _fetch(archive) == 0
    plan = tmp_path / 'single.csv'
    plan.write_text('day,market,reason,expected_closes\n2020-12-18,kospi,extension,\n')
    args = ['--archive', str(archive), '--plan', str(plan)]
    assert openapi.main(args) == 0
    receipt = archive / '.verified-market-days.json'
    assert not receipt.exists()
    assert openapi.main([*args, '--fetch', '--idle-confirmed']) == 0
    assert receipt.exists()
    read = Mock(wraps=openapi.read_snapshot)
    monkeypatch.setattr(openapi, 'read_snapshot', read)
    assert openapi.main(args) == 0
    read.assert_not_called()
    _access(tmp_path, ['etf'])
    assert openapi.main(args) == 1
    send.assert_called_once()


@pytest.mark.parametrize('status', ['401', 403, '429'])
@pytest.mark.parametrize('message', ['never print me', 'fake-key-for-transport-test'])
def test_provider_error_in_success_envelope_pauses_requests(session, message, status, capsys):
    archive, send = session
    send.return_value = httpx.Response(200, json={'respCode': status, 'respMsg': message})
    assert _fetch(archive) == 1
    openapi.access.now.return_value += timedelta(minutes=1)
    assert _fetch(archive) == 1
    send.assert_called_once()
    assert message not in str(capsys.readouterr())
    assert not list(archive.rglob('*.json'))
    assert openapi.main(['--status']) == 0
    info = json.loads(capsys.readouterr().out)
    assert 'failure circuit open' in info['blocks']
    assert ('authentication requires manual correction' in info['blocks']) == (str(status) != '429')


def test_history_checks_approved_market_before_reading_snapshot_bytes(session, tmp_path, monkeypatch):
    from app.krx_archive import history

    root, _ = session
    assert _fetch(root) == 0
    _access(tmp_path, ['etf'])
    digest = Mock(wraps=history.hashlib.file_digest)
    monkeypatch.setattr(history.hashlib, 'file_digest', digest)
    with pytest.raises(ValueError, match='approval unconfirmed'):
        history._input_hash(root, 'openapi')
    digest.assert_not_called()


def _scheduled(root, now, **updates):
    live = root / 'current.json'
    plan = root / 'queue.csv'
    plan.write_text('day,market,reason,expected_closes\n'
                    '2020-12-18,etf,extension,\n2020-12-18,kospi,extension,\n')
    state = dict(schema_version='daily_pipeline_live_v1', active=False, active_run=None,
                 generated_at=now.isoformat(), runs=[{'status': 'partial', 'stages': [{'status': 'partial'}]}],
                 collections=[{'eod_run_id': 3, 'stages': {'bars': {'status': 'completed'}}}])
    live.write_text(json.dumps({**state, **updates}))
    return ['--archive', str(root), '--plan', str(plan), '--when-idle', str(live), '--fetch']


def test_weekend_only_consumes_approved_rows_and_resumes_once(session, tmp_path, capsys):
    root, send = session
    _access(tmp_path, ['kospi'])
    args = _scheduled(root, openapi.access.now())
    assert openapi.main(args) == 0
    assert (root / 'krx-openapi/2020-12-18/kospi.json').is_file()
    assert openapi.main(args) == 0
    openapi.access.now.return_value += timedelta(minutes=5)
    assert openapi.main(args) == 0
    assert send.call_count == 1
    assert 'unapproved=1' in capsys.readouterr().out
    assert not (root / 'krx-openapi/2020-12-18/etf.json').exists()


@pytest.mark.parametrize('updates', [
    {'active': True}, {'runs': [{'status': 'running'}]}, {'collections': [{'status': 'queued'}]},
    {'active_run': {'id': 7}}, {'runs': []}, {'schema_version': 'unknown'},
    {'runs': [{'status': 'completed', 'stages': [{'status': 'running'}]}]},
    {'collections': [{'stages': {'bars': {'status': 'running'}}}]},
    {'collections': [{'stages': {}}]}, {'collections': [{'stages': [None]}]},
    {'generated_at': '2020-12-19T11:00:00'}, {'generated_at': '2020-12-19T12:05:00+09:00'},
    {'generated_at': '2020-12-15T12:00:00+09:00'},
])
def test_scheduled_job_waits_for_proof_of_idle_without_spending_quota(session, updates):
    root, send = session
    assert openapi.main(_scheduled(root, openapi.access.now(), **updates)) == 0
    send.assert_not_called()
    assert not openapi._budget().exists()


def test_scheduled_job_never_resets_auth_or_uses_unapproved_key(session, tmp_path, capsys):
    root, send = session
    args = _scheduled(root, openapi.access.now())
    _access(tmp_path, [], None)
    assert openapi.main(args) == 0
    assert 'service approval unconfirmed' in capsys.readouterr().out
    for flag in ('--auth-fixed', '--idle-confirmed'):
        with pytest.raises(SystemExit):
            openapi.main([*args, flag])
    send.assert_not_called()


def test_idle_snapshot_is_checked_again_when_a_manual_run_starts(session, monkeypatch):
    root, send = session
    args = _scheduled(root, openapi.access.now())
    original = openapi._requests

    def start_during_scan(path):
        jobs = original(path)
        (root / 'current.json').write_text('{"active": true}')
        return jobs

    monkeypatch.setattr(openapi, '_requests', start_during_scan)
    assert openapi.main(args) == 0
    send.assert_not_called()
    assert not openapi._budget().exists()
