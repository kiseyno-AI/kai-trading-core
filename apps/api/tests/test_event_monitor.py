from datetime import datetime

import pytest

from app.analytics import event_monitor as morning
from app.analytics import short_events as job
from app.krx_archive.access import KST
from tests.test_short_thesis import EVENT, REACTION

CODE = '005930'


@pytest.fixture
def clock(tmp_path, monkeypatch):
    tmp_path.chmod(0o700)
    stamp = [datetime(2026, 12, 28, 8, 48, tzinfo=KST)]
    monkeypatch.setattr(job.access, 'now', lambda: stamp[0])
    monkeypatch.setattr(job, 'read_disclosures', lambda archive, session, cutoff: {
        'session': str(session), 'source_day': '2026-12-24', 'cutoff': cutoff.isoformat(),
        'status': 'available', 'skipped': {}, 'symbols': {CODE: [EVENT]},
    })
    monkeypatch.setattr(job, '_stored_news', lambda *a: {})
    monkeypatch.setattr(job, 'read_fundamentals', lambda *a: {})
    monkeypatch.setattr(job, 'capture_sample', lambda *a: pytest.fail('unexpected broker call'))
    monkeypatch.setattr(job, 'execute_observed', lambda *a, **kw: pytest.fail('unexpected model call'))
    return stamp


def test_only_today_and_only_at_the_correct_krx_slot(tmp_path, clock):
    assert morning.run(tmp_path)['status'] == 'frozen'
    assert morning.run(tmp_path)['status'] == 'already_frozen'
    clock[0] = clock[0].replace(day=29, hour=9, minute=6)
    assert morning.run(tmp_path)['status'] == 'no_precommit'
    clock[0] = clock[0].replace(day=25, hour=8, minute=48)
    assert morning.run(tmp_path)['status'] == 'closed'
    clock[0] = clock[0].replace(day=28, hour=9, minute=20)
    assert morning.run(tmp_path)['status'] == 'outside_slot'


def test_independent_candidates_survive_duplicate_tick_without_order_authority(tmp_path, clock, monkeypatch):
    from app.agent_cli.runner import strict_json
    from app.analytics.signal_fundamentals import read_fundamentals
    from tests.test_signal_fundamentals import _filings

    _filings(tmp_path, {'code': '11014', 'month': '09', 'ytd': '50', 'prior_ytd': '40'})
    clock[0] = datetime(2026, 3, 3, 8, 48, tzinfo=KST)
    monkeypatch.setattr(job, 'read_fundamentals', read_fundamentals)
    evt = dict(EVENT, corp_code='00126380', receipt_no='20260227000001')
    monkeypatch.setattr(job, 'read_disclosures', lambda archive, session, cutoff: {
        'session': str(session), 'source_day': '2026-02-27', 'cutoff': cutoff.isoformat(),
        'status': 'available', 'skipped': {}, 'symbols': {CODE: [evt]},
    })
    calls = []

    def reply(prompt, *, schema, expected_model, **kw):
        props = schema['properties']
        out = {k: v['enum'][0] for k, v in props.items() if 'enum' in v}
        if 'quote' in props:
            out.update(quote='계약금액은 최근 매출액의 일부입니다.', qualification='마진 미공개')
        else:
            out.update(thesis='매출 확대 가능', countercase='단가 하락 위험')
        calls.append(prompt)
        return out, {}, {'provider': 'openai', 'model': expected_model.split('/')[1],
                         'fingerprint': {'rollout_size': 4000, 'rollout_mtime_ns': 12345}}

    monkeypatch.setattr(job, 'execute_observed', reply)
    monkeypatch.setattr(job, 'opening_reactions', lambda *a: {CODE: {**REACTION, 'first_price': 10000}})
    assert morning.run(tmp_path)['coverage']['signal_candidates'] == 1
    clock[0] = clock[0].replace(hour=9, minute=6)
    assert morning.run(tmp_path)['status'] == 'observed'
    path = tmp_path / 'event-monitor/2026-03-03-watch.json'
    before = path.read_bytes()
    report = strict_json(before)
    assert report['advisory_only'] is True
    short, signal = report['short'][0], report['signal'][0]
    assert short['symbol'] == signal['symbol'] == CODE
    assert short['status'] == 'up_watch' and short['horizon_sessions'] == 3
    assert short['invalidate_at_bps'] == 62.5
    assert signal['status'] == 'relative_watch' and signal['horizon_sessions'] == 20
    assert signal['benchmark'] == '069500' and 'invalidate_at_bps' not in signal
    assert morning.run(tmp_path)['status'] == 'already_observed'
    assert path.read_bytes() == before and len(calls) == 4


def test_receipt_only_positive_call_is_not_a_confirmed_watch(tmp_path, clock, monkeypatch):
    from app.agent_cli.runner import strict_json
    from tests.test_short_thesis import responses

    morning.run(tmp_path)
    clock[0] = clock[0].replace(hour=9, minute=6)
    monkeypatch.setattr(job, '_reactions', lambda *a: {
        CODE: {'status': 'receipt_only', 'open_to_snapshot_bps': 110, 'quoted_spread_bps': 9,
               'halt_status_unverified': True, 'business_day_unverified': True},
    })

    def reply(prompt, *, schema, expected_model, **kw):
        role = 'event-summarizer' if 'quote' in schema['properties'] else 'short-event-decider'
        return responses([])(role, prompt, schema), {}, {
            'provider': 'openai', 'model': expected_model.split('/')[1],
            'fingerprint': {'rollout_size': 4000, 'rollout_mtime_ns': 12345},
        }

    monkeypatch.setattr(job, 'execute_observed', reply)
    result = morning.run(tmp_path)
    assert result['short'] == 1 and result['signal'] == 0
    path = tmp_path / 'event-monitor/2026-12-28-watch.json'
    data = strict_json(path.read_bytes())
    assert data['short'][0]['status'] == 'observation_only'
    assert data['short'][0]['direction'] == 'higher'
    assert result['watches'] == 0
    path.write_bytes(b'{}')
    with pytest.raises(ValueError):
        morning.run(tmp_path)


def test_scheduled_news_and_sample_use_the_frozen_session_once(tmp_path, clock, monkeypatch):
    steps = []
    monkeypatch.setattr(morning.event_receipts, 'prepare', lambda *a: steps.append('receipts'))
    clock[0] = clock[0].replace(minute=18)
    morning.run(tmp_path)
    clock[0] = clock[0].replace(minute=34)
    async def stub_news(root, panel, opening, stored):
        steps.append('news')
        return {'status': 'no_missing_targets'}
    monkeypatch.setattr(job.preopen_news, 'prepare', stub_news)
    morning.run(tmp_path)
    clock[0] = clock[0].replace(minute=49)
    morning.run(tmp_path)
    clock[0] = clock[0].replace(hour=9, minute=5)
    monkeypatch.setattr(job, 'capture_sample', lambda root, session, symbols: steps.append(symbols))
    morning.run(tmp_path)
    assert steps == ['receipts', 'news', {CODE}]


def test_config_check_does_not_take_a_slot(tmp_path, monkeypatch, capsys):
    from app.internal import event_models

    credentials = tmp_path / 'config'
    credentials.write_text('DART_API_KEY=local_unused_value\nIGNORED_CREDENTIAL=unexpected')
    monkeypatch.delenv('IGNORED_CREDENTIAL', raising=False)
    credentials.chmod(0o600)
    tmp_path.chmod(0o700)
    monkeypatch.setattr(morning, 'run', lambda *a: pytest.fail('unexpected scheduled step'))
    monkeypatch.setenv('DART_API_KEY', '')
    monkeypatch.setenv('DB_AUTO_UPGRADE', 'false')
    event_models.main(['--check', '--archive', str(tmp_path), '--credentials', str(credentials)])
    assert 'IGNORED_CREDENTIAL' not in event_models.os.environ
    out = capsys.readouterr().out
    assert 'configuration' in out and 'local_unused_value' not in out
    assert list(tmp_path.iterdir()) == [credentials]


def test_verified_abstention_can_be_challenged_by_timely_news(tmp_path, clock, monkeypatch):
    from tests.test_event_comparison import news
    from tests.test_short_thesis import responses

    article = news()
    monkeypatch.setattr(job, '_stored_news', lambda *a: {CODE: [article]})
    morning.run(tmp_path)
    clock[0] = clock[0].replace(hour=9, minute=14, second=35)
    monkeypatch.setattr(job, 'opening_reactions', lambda *a: {CODE: REACTION})
    timeouts = []

    def reply(prompt, *, schema, expected_model, timeout, **kw):
        timeouts.append(timeout)
        props = schema['properties']
        role = 'event-summarizer' if 'quote' in props else 'short-event-decider'
        patch = {'view': 'abstain', 'invalidation': 'none'}
        if 'news_id' in props:
            patch = {'news_use': 'incremental', 'news_id': article['evidence_id'], 'news_quote': '조건 일부 미공개'}
        return responses([], second=patch)(role, prompt, schema), {}, {
            'provider': 'openai', 'model': expected_model.split('/')[1],
            'fingerprint': {'rollout_size': 4000, 'rollout_mtime_ns': 12345},
        }

    monkeypatch.setattr(job, 'execute_observed', reply)
    assert morning.run(tmp_path)['watches'] == 1
    assert timeouts == [25, 25, 25]


def test_one_unavailable_issuer_does_not_erase_remaining_work(tmp_path, clock, monkeypatch):
    monkeypatch.setattr(job, 'read_disclosures', lambda archive, session, cutoff: {
        'session': str(session), 'source_day': '2026-12-24', 'cutoff': cutoff.isoformat(),
        'status': 'available', 'skipped': {}, 'symbols': {CODE: [EVENT], '000660': [dict(EVENT, corp_code='00164779')]},
    })
    morning.run(tmp_path)
    clock[0] = clock[0].replace(hour=9, minute=6)
    monkeypatch.setattr(job, 'opening_reactions', lambda *a: {CODE: REACTION, '000660': {'status': 'incomplete'}})

    def interrupted(*a, **kwargs):
        raise RuntimeError('isolated delivery failure')
    monkeypatch.setattr(job, 'execute_observed', interrupted)
    result = morning.run(tmp_path)
    assert result['short'] == 2 and result['unverified'] == 1
    assert not result['watches']
