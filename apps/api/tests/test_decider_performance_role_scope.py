from copy import deepcopy
from datetime import date

import pytest

from app.agent_context import orchestrator as orchestrator_module
from app.agent_context.orchestrator import AgentFeedbackOrchestrator
from app.agent_context.orchestrator_helpers import (
    compressed_batch_item_for_prompt,
    trim_batch_item_for_prompt,
)


MARKET_DATE = date(2026, 11, 30)
CUTOFF = '2026-11-30T08:00:00+00:00'
SIGNAL_CRITERIA = {
    'schema_version': 'signal_decider_performance_criteria_v1',
    'status': 'ready',
    'source': 'published_weekly_learning_artifact',
    'request': {'horizon_days': 5},
    'artifact': {
        'artifact_version': 'signal-weekly-h5',
        'content_sha256': 'a' * 64,
    },
    'usage_policy': {
        'model_guidance_eligible': True,
        'deterministic_gate_eligible': False,
        'manual_review_only': True,
        'allow_buy_authorization': False,
    },
}


def prepare(monkeypatch, *, published=SIGNAL_CRITERIA):
    calls = []

    def latest(**kwargs):
        calls.append(kwargs)
        return deepcopy(published)

    def no_calibration(**kwargs):
        raise AssertionError('this request must not build a signal calibration fallback')

    monkeypatch.setattr(
        orchestrator_module.signal_decider_weekly_learning_service,
        'get_latest_performance_criteria', latest,
    )
    monkeypatch.setattr(
        orchestrator_module.signal_decider_calibration_service,
        'build_report', no_calibration,
    )
    monkeypatch.setattr(
        orchestrator_module.signal_decider_loop_service,
        'get_active_policy_context', lambda: {'current_version': 'signal-policy'},
    )
    monkeypatch.setattr(
        orchestrator_module.monitor_learning, 'get_learning_context',
        lambda *, role, as_of: {'role': role, 'authority': 'advisory_only'},
    )
    return calls


def payload(service, role, **policy_kwargs):
    policy = service._build_decider_policy_context(
        role=role, market_date=MARKET_DATE, **policy_kwargs,
    )
    return service._build_signal_decider_payload(
        item={'symbol': '005930', 'market_date': MARKET_DATE.isoformat()},
        market_date=MARKET_DATE, request_run_id='performance-role-scope',
        market_context={}, upstream_summaries={}, upstream_traceability={},
        signal_decider_policy=policy, agent_name=role,
        source_knowledge_cutoff_at=CUTOFF,
    )


def test_signal_h5_weekly_feedback_never_enters_short_term_dispatch(monkeypatch):
    calls = prepare(monkeypatch)
    request = payload(AgentFeedbackOrchestrator(), 'short-term-decider')

    policy = request['signal_decider_policy']
    assert 'performance_criteria' not in policy
    assert policy['monitor_learning']['role'] == 'short-term-decider'
    assert policy['advisory_planning']['authority'] == 'advisory_only'
    assert calls == []


@pytest.mark.parametrize('render', [lambda value: value, trim_batch_item_for_prompt, compressed_batch_item_for_prompt])
def test_signal_keeps_its_weekly_feedback_and_each_role_keeps_its_learning(monkeypatch, render):
    calls = prepare(monkeypatch)
    service = AgentFeedbackOrchestrator()
    signal = render(payload(service, 'signal-decider'))['signal_decider_policy']
    short = render(payload(service, 'short-term-decider'))['signal_decider_policy']

    assert signal['performance_criteria'] == SIGNAL_CRITERIA
    assert signal['monitor_learning']['role'] == 'signal-decider'
    assert 'performance_criteria' not in short
    assert short['monitor_learning']['role'] == 'short-term-decider'
    assert calls == [{'as_of_date': MARKET_DATE}]


@pytest.mark.parametrize('published', [None, SIGNAL_CRITERIA])
def test_short_term_has_no_signal_calibration_or_artifact_dependency(monkeypatch, published):
    prepare(monkeypatch, published=published)

    def unavailable(**kwargs):
        raise AssertionError('short-term must not depend on a signal weekly artifact')

    monkeypatch.setattr(
        orchestrator_module.signal_decider_weekly_learning_service,
        'get_latest_performance_criteria', unavailable,
    )
    request = payload(
        AgentFeedbackOrchestrator(), 'short-term-decider',
        expected_weekly_policy_binding={
            'artifact_version': 'signal-weekly-h5', 'content_sha256': 'a' * 64,
        },
    )
    assert 'performance_criteria' not in request['signal_decider_policy']
    assert request['signal_decider_policy']['monitor_learning']['role'] == 'short-term-decider'


def test_signal_artifact_updates_change_only_signal_input_generations(monkeypatch):
    prepare(monkeypatch)
    service = AgentFeedbackOrchestrator()
    before = {role: payload(service, role) for role in ('signal-decider', 'short-term-decider')}
    updated = deepcopy(SIGNAL_CRITERIA)
    updated['artifact']['content_sha256'] = 'b' * 64
    monkeypatch.setattr(
        orchestrator_module.signal_decider_weekly_learning_service,
        'get_latest_performance_criteria', lambda **kwargs: updated,
    )
    after = {role: payload(service, role) for role in before}

    for key in ('decision_input_generation', 'durable_decision_input_generation'):
        assert before['signal-decider'][key]['policy_context_fingerprint'] != after['signal-decider'][key]['policy_context_fingerprint']
        assert before['short-term-decider'][key] == after['short-term-decider'][key]


@pytest.mark.parametrize('durable', [False, True])
@pytest.mark.parametrize('legacy_gate_eligibility', [False, True, None, 0])
def test_only_explicitly_advisory_legacy_short_feedback_is_frozen(
    monkeypatch, durable, legacy_gate_eligibility,
):
    prepare(monkeypatch)
    service = AgentFeedbackOrchestrator()
    legacy_criteria = deepcopy(SIGNAL_CRITERIA)
    legacy_criteria['usage_policy']['deterministic_gate_eligible'] = legacy_gate_eligibility
    legacy_request = service._build_signal_decider_payload(
        item={'symbol': '005930', 'market_date': MARKET_DATE.isoformat()},
        market_date=MARKET_DATE, request_run_id='performance-role-scope',
        market_context={}, upstream_summaries={}, upstream_traceability={},
        signal_decider_policy={'performance_criteria': legacy_criteria},
        agent_name='short-term-decider', source_knowledge_cutoff_at=CUTOFF,
    )
    monkeypatch.setattr(
        orchestrator_module.agent_context_read_service, 'get_symbol_day_context',
        lambda **kwargs: {'items': [{'symbol': '005930', 'market_date': MARKET_DATE.isoformat()}]},
    )
    monkeypatch.setattr(
        orchestrator_module, '_split_requested_symbols_by_agent_feedback_eligibility_with_diagnostics',
        lambda **kwargs: (['005930'], [], {'records_by_symbol': {}}),
    )
    monkeypatch.setattr(orchestrator_module.runtime_feedback_state_store, 'get_run', lambda *args, **kwargs: None)
    monkeypatch.setattr(orchestrator_module.agent_context_reuse_service, 'build_latest_decisions', lambda **kwargs: {})
    monkeypatch.setattr(orchestrator_module, 'UPSTREAM_SUMMARY_ROLES', ())

    def unavailable(**kwargs):
        raise AssertionError('legacy short advisory evidence must not be reloaded')

    monkeypatch.setattr(
        orchestrator_module.signal_decider_weekly_learning_service,
        'get_latest_performance_criteria', unavailable,
    )

    failures = service._revalidate_decider_dispatch_inputs(
        market_date=MARKET_DATE, request_run_id='performance-role-scope',
        source_items=[legacy_request], source_context_scope_symbols=['005930'],
        eligibility_scope_symbols=['005930'], fs_div='CFS', disclosures_limit=5,
        revalidate_market_context=False, durable_source_generation=durable,
        source_knowledge_cutoff_at=CUTOFF,
    )
    if legacy_gate_eligibility is False:
        assert failures == {}
    else:
        reasons = failures[('short-term-decider', '005930')]['reasons']
        assert 'policy_context_changed' in {reason['code'] for reason in reasons}
