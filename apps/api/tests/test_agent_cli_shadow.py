import json
from datetime import date

import pytest

from app.agent_cli import shadow

DAY = date(2026, 12, 14)
ROLE = 'technical-summarizer'


def fixture_row(symbol='005930'):
    return {'context': {'symbol': symbol, 'market_date': DAY.isoformat(),
                        'company': {'market': 'KOSPI'}, 'session_key': 'private-key'},
            'source_id': '7', 'baseline': {'summary': 'original answer'},
            'baseline_metrics': {'input_tokens': 10}}


def answer(symbol):
    return {'items': [{'symbol': symbol, 'feedback': {
        'symbol': symbol, 'market_date': DAY.isoformat(), 'role': ROLE, 'summary': '추세 확인',
        'confidence': 0.8, 'details': {}, 'risk_flags': [], 'improvement_notes': [],
    }}]}


def test_independent_symbol_result_is_reused_only_for_the_same_evidence(tmp_path, monkeypatch):
    calls = []

    def fake(prompt, **kwargs):
        assert 'original answer' not in prompt and 'private-key' not in prompt
        assert 'reference close' in prompt
        calls.append(prompt)
        response = answer('005930')
        response['items'][0]['feedback']['risk_flags'] = ['gap', 'gap']
        return response, {'input_tokens': 19}, {}

    monkeypatch.setattr(shadow, 'execute_observed', fake)
    row = fixture_row()

    def run():
        return shadow.observe(tmp_path, ROLE, DAY, '005930', row, dry_run=False)

    result = run()
    assert result['status'] == 'ok' and result['feedback']['confidence'] == 0.8
    row['baseline_metrics']['input_tokens'] = 20
    cached = run()
    assert cached['cached'] and len(calls) == 1
    assert result['feedback']['risk_flags'] == cached['feedback']['risk_flags'] == ['gap']
    assert cached['baseline_metrics']['input_tokens'] == 20
    row['context']['close_price'] = 10
    assert not run()['cached'] and len(calls) == 2
    assert 'original answer' not in json.dumps(result)
    for path in tmp_path.rglob('*.json'):
        assert 'private-key' not in path.read_text() and path.stat().st_mode & 0o077 == 0



@pytest.mark.parametrize('role', shadow.ROLES)
def test_only_assigned_role_context_is_loaded(role):
    text, options = shadow.profile(role)
    root = shadow.ROLE_ROOT / role
    assert text.startswith(f'# {role}\n')
    assert (root / 'MEMORY.md').read_text().strip() in text
    assert (root / 'skills/analysis/SKILL.md').read_text().strip() in text
    assert all((shadow.ROLE_ROOT / other / 'MEMORY.md').read_text().strip() not in text
               for other in shadow.ROLES if other != role)
    assert options['timeout_seconds'] > 0


def test_concurrent_requests_cannot_launch_the_same_observation_twice(tmp_path, monkeypatch):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier

    gate = Barrier(2)
    sent = []

    def fake(prompt, **kwargs):
        sent.append(1)
        return answer('005930'), {}, {}

    def request(_):
        gate.wait(timeout=10)
        return shadow.observe(tmp_path, ROLE, DAY, '005930', fixture_row(), dry_run=False)

    monkeypatch.setattr(shadow, 'execute_observed', fake)
    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(request, range(2)))
    assert len(sent) == 1 and sum(r['cached'] for r in results) == 1
    assert all(r['status'] == 'ok' for r in results)


@pytest.mark.parametrize('role', shadow.ROLES)
def test_profile_includes_only_the_matching_canonical_analyst_contract(role):
    from app.agent_context.roles import DEFAULT_AGENT_NAMES

    prompt, _ = shadow.profile(role)
    for name in DEFAULT_AGENT_NAMES:
        canonical = shadow.ROLE_ROOT.parent / 'openclaw' / 'v1' / name / 'AGENTS.md'
        assert (canonical.read_text(encoding='utf-8').strip() in prompt) == (name == role)


def test_canonical_contract_changes_prevent_stale_reuse(tmp_path, monkeypatch):
    import shutil

    root = tmp_path / 'contracts'
    shutil.copytree(shadow.ROLE_ROOT / ROLE, root / 'codex' / ROLE)
    canonical = root / 'openclaw' / 'v1' / ROLE / 'AGENTS.md'
    canonical.parent.mkdir(parents=True)
    monkeypatch.setattr(shadow, 'ROLE_ROOT', root / 'codex')
    monkeypatch.setattr(shadow, 'execute_observed', lambda *args, **kw: (answer('005930'), {}, {}))

    def request(cached_only=False):
        return shadow.observe(tmp_path, ROLE, DAY, '005930', fixture_row(), dry_run=False, cached_only=cached_only)

    with pytest.raises(FileNotFoundError):
        request()
    canonical.write_text('Calibration A')
    assert request()['status'] == 'ok'
    assert request(True)['cached']
    canonical.write_text('Calibration B')
    assert request(True)['error'] == 'cache_miss'


@pytest.mark.parametrize('role', ['signal-decider', 'short-term-decider'])
def test_standalone_decider_pins_model_and_effort_and_scopes_cache(tmp_path, role, monkeypatch):
    from tests.test_agent_cli_contracts import SYMBOL, example

    calls = []

    def observe_model(prompt, **kwargs):
        calls.append(kwargs)
        return example(role), {}, {}

    monkeypatch.setattr(shadow, 'execute_observed', observe_model)
    row = fixture_row(SYMBOL)
    result = shadow.observe(tmp_path, role, DAY, SYMBOL, row, dry_run=False)
    assert result['status'] == 'ok'
    assert calls[0]['expected_model'] == result['model'] == 'openai/gpt-6.3-astra'
    assert calls[0]['effort'] == result['reasoning_effort'] == 'ultra'
    from app.agent_cli import __main__ as cli

    monkeypatch.setattr(shadow, 'STATE', tmp_path)
    assert cli._history(role, DAY)[0]['current_profile_ok'] == 1
    key = 'OPENCLAW_' + role.upper().replace('-', '_') + '_EXPECTED_MODEL'
    monkeypatch.setenv(key, 'openai/different-model')
    other = shadow.observe(tmp_path, role, DAY, SYMBOL, row, dry_run=False, cached_only=True)
    assert other['error'] == 'cache_miss'
    assert cli._history(role, DAY)[0]['current_profile_ok'] == 0
    assert len(calls) == 1


@pytest.mark.parametrize(('role', 'effort'), [
    ('technical-summarizer', 'high'), ('fundamental-summarizer', 'medium'),
    ('weekly-analyst', 'ultra'), ('data-integrity-auditor', 'medium'), ('eod-summarizer', 'low'),
])
def test_analyst_comparison_model_and_effort_are_explicit_except_eod(tmp_path, role, effort):
    from tests.test_agent_cli_advisory import DAY as REPORT_DAY
    from tests.test_agent_cli_advisory import _daily, _weekly

    if role in ('weekly-analyst', 'data-integrity-auditor'):
        inputs = {'source_id': 'report', 'context': _weekly() if role == 'weekly-analyst' else _daily()}
        symbol, day = 'report', REPORT_DAY
    else:
        inputs, symbol, day = fixture_row(), '005930', DAY
    record = shadow.observe(tmp_path, role, day, symbol, inputs, dry_run=True, cached_only=False)
    assert shadow.profile(role)[1]['reasoning_effort'] == effort
    if role == 'eod-summarizer':
        assert 'model' not in record and 'reasoning_effort' not in record
        assert shadow.profile(role)[1]['timeout_seconds'] == 180
    else:
        assert record['model'] == 'openai/gpt-6.3-astra' and record['reasoning_effort'] == effort
