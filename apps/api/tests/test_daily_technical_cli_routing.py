"""A daily KRX request opts in explicitly. Generic retry clients stay unchanged."""

from datetime import UTC, date, datetime

import pytest

from app.agent_context import retry_service as retry
from app.agent_context.roles import SUMMARIZER_AGENT_NAMES
from app.core.settings import Settings, settings
from app.eod import daily_pipeline_stages as stages
from app.eod import pykrx_pipeline_runner as scheduled

DAY = date(2026, 11, 23)
CUTOFF = datetime(2026, 11, 23, 12, tzinfo=UTC)
TECH = 'technical-summarizer'


@pytest.fixture
def requested(monkeypatch):
    calls = []

    def capture(*, config, **kwargs):
        calls.append(config)
        return {'status': 'completed'}

    monkeypatch.setattr(retry.agent_feedback_retry_service, 'run_retry_cycles', capture)
    monkeypatch.setattr(retry.agent_feedback_prerequisite_service, 'inspect_feedback_prerequisites',
                        lambda **kw: {'ready': True})
    for module in (scheduled, stages):
        monkeypatch.setattr(module, 'get_market_state', dict)
        monkeypatch.setattr(module, 'build_expired_decision_replay_result', lambda **kw: None)
    return calls


def test_default_keeps_existing_runtime(monkeypatch):
    monkeypatch.delenv('KRX_DAILY_TECHNICAL_CODEX_ENABLED', raising=False)
    assert Settings().krx_daily_technical_codex_enabled is False
    monkeypatch.setenv('KRX_DAILY_TECHNICAL_CODEX_ENABLED', 'true')
    assert Settings().krx_daily_technical_codex_enabled is True
    assert retry.FeedbackRetryCycleConfig(market_date=DAY, roles=(TECH,)).technical_codex_enabled is False


@pytest.mark.parametrize('enabled', [False, True])
def test_scheduled_routes_only_the_summary_stage(monkeypatch, requested, enabled):
    monkeypatch.setattr(settings, 'krx_daily_technical_codex_enabled', enabled)
    for followup in (scheduled._run_daily_feedback_followup, scheduled._run_daily_signal_decider_followup):
        followup(market_date=DAY.isoformat(), enabled=True, knowledge_cutoff_at=CUTOFF)
    summary, deciders = requested
    assert summary.technical_codex_enabled is enabled
    assert summary.reuse_existing and summary.knowledge_cutoff_at == CUTOFF
    assert deciders.technical_codex_enabled is False


@pytest.mark.parametrize('enabled', [False, True])
def test_explicit_stage_and_exact_recovery_preserve_scope(monkeypatch, requested, enabled):
    monkeypatch.setattr(settings, 'krx_daily_technical_codex_enabled', enabled)
    service = stages.DailyPipelineStageService()
    options = {
        'market_date': DAY.isoformat(), 'markets': ['KOSPI'], 'symbols': ['005930'],
        'force': False, 'bypass_prerequisite_gate': False, 'fs_div': 'CFS', 'symbol_limit': None,
        'symbol_offset': 0, 'capture_limit': 10, 'retry_cycles': 1, 'feedback_max_cycles': 3,
        'feedback_outer_batch_size': 20, 'reuse_existing_feedback': True,
        'feedback_knowledge_cutoff_at': CUTOFF,
    }
    service._execute_stage('agent_feedback_summaries', **options)
    service._execute_stage('signal_decider', **options)
    override = {
        'roles': [TECH], 'requested_symbols': ['005930'], 'policy_context_as_of_date': DAY,
        'role_symbol_scopes': {TECH: ['005930']}, 'feedback_scope_mode': 'decider_scope_fast_path',
        'outer_batch_size': 1, 'point_in_time_recovery': True,
    }
    service._execute_stage('agent_feedback_summaries', feedback_retry_config_override=override,
                           feedback_reuse_parent_run_id='prior', **options)
    summary, deciders, resumed = requested
    assert summary.technical_codex_enabled is resumed.technical_codex_enabled is enabled
    assert deciders.technical_codex_enabled is False
    assert resumed.roles == (TECH,) and resumed.role_symbol_scopes == {TECH: ['005930']}
    assert resumed.point_in_time_recovery and resumed.knowledge_cutoff_at == CUTOFF
    assert resumed.reuse_existing and resumed.reuse_parent_run_id == 'prior'


@pytest.mark.parametrize(('roles', 'enabled'), [
    (SUMMARIZER_AGENT_NAMES, True), ((TECH,), True), ((TECH,), False),
])
def test_child_dispatch_shares_one_daily_runtime_across_chunks_and_retry(monkeypatch, roles, enabled):
    from tests.test_feedback_retry_cycles import (
        RecordingRunStateService,
        _role_state,
        _snapshot,
    )

    # One symbol is already complete. The second technical symbol needs a single retry.
    symbols = ('000050', '000660', '005930')
    service = retry.AgentFeedbackRetryService()
    state = RecordingRunStateService()
    calls = []

    def dispatch(**kwargs):
        first_failure = kwargs['roles'] == [TECH] and kwargs['symbols'] == ['000660'] and not any(
            call['roles'] == [TECH] for call in calls
        )
        calls.append(kwargs)
        return {'request': {'roles': kwargs['roles'], 'symbols': kwargs['symbols']},
                'summary': {'status': 'failed' if first_failure else 'completed',
                            'completed': int(not first_failure), 'failed': int(first_failure)}}

    def snapshot(**kwargs):
        by_role = {}
        for role in roles:
            attempted = [call['symbols'][0] for call in calls if call['roles'] == [role]]
            pending = tuple(s for s in symbols[1:] if s not in attempted)
            failed = ('000660',) if role == TECH and attempted.count('000660') == 1 else ()
            by_role[role] = _role_state(
                role=role, symbols=symbols, failed=failed, boundary_pending=pending,
                completed=tuple(s for s in symbols if s not in pending + failed),
                retry_pending=pending + failed,
            )
        return _snapshot(market_date=DAY.isoformat(), symbols=symbols, role_states=by_role)

    monkeypatch.setattr(retry, 'agent_context_feedback_run_state_service', state)
    monkeypatch.setattr(retry.agent_feedback_orchestrator, 'dispatch_for_symbols', dispatch)
    monkeypatch.setattr(retry, 'load_agent_feedback_eligibility_records', lambda **kw: [])
    monkeypatch.setattr(service, '_get_retry_progress', lambda **kw: {'summary': {'pending_symbols': 0}})
    monkeypatch.setattr(service, '_build_role_sequence_snapshot', snapshot)
    service._run_retry_cycles_admitted(
        config=retry.FeedbackRetryCycleConfig(
            market_date=DAY, roles=roles, symbols=symbols, outer_batch_size=1,
            knowledge_cutoff_at=CUTOFF, role_symbol_scopes={role: symbols for role in roles},
            technical_codex_enabled=enabled,
        ),
        prerequisites={'ready': True}, preloaded_eligible_symbols=symbols, effective_knowledge_cutoff_at=CUTOFF,
    )
    technical = [call for call in calls if call['roles'] == [TECH]]
    assert [call['symbols'] for call in technical] == [['000660'], ['005930'], ['000660']]
    assert all('000050' not in call['symbols'] for call in calls)
    for role in set(roles) - {TECH}:
        assert [c['symbols'] for c in calls if c['roles'] == [role]] == [['000660'], ['005930']]
    assert all('technical_codex' not in call for call in calls if call['roles'] != [TECH] or not enabled)
    if enabled:
        from app.agent_context.technical_codex import DailyTechnicalCodex

        runtime = technical[0]['technical_codex']
        assert isinstance(runtime, DailyTechnicalCodex)
        assert all(call['technical_codex'] is runtime for call in technical)
    assert state.started[0]['request_payload']['technical_codex_enabled'] is enabled
    assert state.finished[0]['summary_payload']['request']['technical_codex_enabled'] is enabled
