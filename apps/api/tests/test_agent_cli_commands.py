from datetime import date
import json

import pytest

from app.agent_cli import __main__ as cli, cohort, shadow
from app.agent_cli.runner import AgentError
from app.agent_context.roles import DEFAULT_AGENT_NAMES

ROLE = 'technical-summarizer'
DAY = '2026-12-14'
ARGS = ['run', ROLE, '--date', DAY, '--all']


@pytest.fixture
def isolated(monkeypatch, tmp_path):
    monkeypatch.setattr(shadow, 'STATE', tmp_path)
    calls = []

    def load(role, day):
        assert role == ROLE and day == date.fromisoformat(DAY)
        return {s: dict(source_id='secret-run-id', context={
            'symbol': s, 'market_date': DAY, 'market': 'KOSPI', 'session_key': 'private-key',
        }, baseline={'confidence': 0.6, 'summary': 'secret-baseline'}) for s in ('000050', '0017J0')}

    def execute(prompt, **kwargs):
        calls.append(prompt)
        [row] = json.loads(prompt.split('Assigned batch payload:\n')[1])
        return {'items': [{'symbol': row['symbol'], 'feedback': {
            'role': ROLE, 'symbol': row['symbol'], 'market_date': DAY, 'summary': '모델 요약',
            'confidence': 0.8, 'details': {}, 'risk_flags': [], 'improvement_notes': [],
        }}]}, {'input_tokens': 10}, {}

    monkeypatch.setattr(shadow, 'execute_observed', execute)
    monkeypatch.setattr(cohort, 'load_cohort', load)
    return calls


def invoke(capsys, args, code=0):
    assert cli.main(args) == code
    raw = capsys.readouterr().out
    assert not any(key in raw for key in ('private-key', 'secret-run-id', 'secret-baseline', '모델 요약'))
    return json.loads(raw)


def test_management_and_previews_are_offline(capsys, isolated, tmp_path):
    assert set(invoke(capsys, ['list'])['roles']) == {*DEFAULT_AGENT_NAMES, 'weekly-analyst', 'data-integrity-auditor'}
    assert 'reference close' in invoke(capsys, ['memory', ROLE])['memory']
    assert invoke(capsys, ['status', ROLE])['roles'][ROLE]['ok'] == 0
    assert invoke(capsys, ARGS + ['--dry-run'])['comparison']['dry_run'] == 2
    assert invoke(capsys, ARGS + ['--cached-only'], 1)['errors'] == {'cache_miss': 2}
    assert not isolated and not list(tmp_path.iterdir())


def test_private_observations_can_be_compared_offline(capsys, isolated, tmp_path):
    first = invoke(capsys, ARGS + ['--workers', '2'])
    assert first['comparison']['paired'] == 2 and first['cached'] == 0
    assert first['comparison']['confidence']['mean_absolute_gap'] == pytest.approx(0.2)
    assert first['shadow_only'] and len(isolated) == 2
    assert invoke(capsys, ARGS + ['--cached-only'])['cached'] == 2
    assert invoke(capsys, ARGS)['cached'] == 2 and len(isolated) == 2
    info = invoke(capsys, ['status', ROLE])['roles'][ROLE]
    assert info['ok'] == info['current_profile_ok'] == 2
    logs = invoke(capsys, ['logs', ROLE, '--date', DAY, '--limit', '1'])['records']
    assert len(logs) == 1 and logs[0]['status'] == 'ok' and logs[0]['current_profile']
    assert (tmp_path / ROLE / DAY / logs[0]['file']).is_file()
    assert list((tmp_path / 'reports' / ROLE / DAY).glob('*.json'))
    target = tmp_path / ROLE / DAY / logs[0]['file']
    target.write_text('{}')
    assert invoke(capsys, ARGS, 1)['errors']['invalid_cached_observation'] == 1
    assert len(isolated) == 2


def test_rate_limit_pauses_new_work(capsys, isolated, monkeypatch):
    def stop(*args, **kwargs):
        isolated.append(1)
        raise AgentError('codex_rate_limited')

    monkeypatch.setattr(shadow, 'execute_observed', stop)
    report = invoke(capsys, ARGS, 1)
    assert report['errors'] == {'codex_rate_limited': 1} and report['not_attempted'] == 1
    assert len(isolated) == 1


def test_reject_missing_or_out_of_scope_arguments(capsys, isolated):
    for args in (ARGS[:-1], ARGS + ['--symbol', '000050'], ARGS + ['--workers', '4'],
                 ARGS + ['--dry-run', '--cached-only'], ['memory', '../signal-decider']):
        with pytest.raises(SystemExit):
            cli.main(args)
        capsys.readouterr()
    assert invoke(capsys, ARGS[:-1] + ['--symbol', '005930'], 1)['error'] == 'symbol_not_in_cohort'
    assert not isolated


def test_review_does_not_load_cohort_or_pass_arbitrary_report_fields(capsys, isolated, tmp_path, monkeypatch):
    role = 'data-integrity-auditor'
    path = tmp_path / 'report.json'
    args = ['review', role, '--date', DAY, '--report', str(path)]
    path.write_text('{"a":1,"a":2}')
    assert invoke(capsys, args, 1)['error'] == 'invalid_report'
    path.write_text(json.dumps({
        'market_date': DAY, 'runs': [dict(id=1, status='completed', completed_at=DAY, updated_at=DAY)],
        'status': 'ok', 'findings': {}, 'stage_attention': {}, 'bars': 10, 'counts': {ROLE: 1},
        'proof_digests': {stage: 'a'*64 for stage in (
            'agent_feedback_summaries', 'signal_decider', 'next_open_execution_plan')},
        'secret': 'private-key',
    }))

    def review(prompt, **kwargs):
        assert kwargs['effort'] == 'medium' and kwargs['expected_model'] == 'openai/gpt-6.3-astra'
        assert 'private-key' not in prompt
        return dict(role=role, market_date=DAY, advisory_only=True, summary='검토',
                    evidence_ids=['daily.coverage'], review_notes=[]), {}, {}

    monkeypatch.setattr(shadow, 'execute_observed', review)
    assert invoke(capsys, args)['comparison']['valid'] == 1
    assert invoke(capsys, args + ['--cached-only'])['cached'] == 1


def test_show_returns_only_requested_validated_feedback(capsys, isolated):
    args = ARGS[:-1] + ['--symbol', '0017J0', '--show']
    assert cli.main(args) == 0
    data = json.loads(capsys.readouterr().out)
    assert data['feedback']['symbol'] == '0017J0' and data['feedback']['summary'] == '모델 요약'
    assert 'secret-baseline' not in json.dumps(data) and 'secret-run-id' not in json.dumps(data)
    assert cli.main(args + ['--cached-only']) == 0
    assert json.loads(capsys.readouterr().out)['feedback'] == data['feedback']
    assert invoke(capsys, ARGS + ['--show'], 1)['error'] == 'select_one_result'
    assert len(isolated) == 1


def test_installed_symlink_finds_its_release_from_an_unrelated_directory(tmp_path):
    import os
    from pathlib import Path
    import subprocess
    import sys

    binary = tmp_path / 'kai-agent'
    binary.symlink_to(Path(__file__).resolve().parents[3] / 'scripts' / 'kai-agent')
    result = subprocess.run([str(binary), 'list'], cwd=tmp_path,
                            env={'PATH': os.defpath, 'KAI_AGENT_PYTHON': sys.executable},
                            text=True, capture_output=True, timeout=20)
    assert result.returncode == 0 and ROLE in json.loads(result.stdout)['roles']
