from copy import deepcopy
from datetime import date
import json
from types import SimpleNamespace

import pytest

from app.agent_context import orchestrator as orchestrator_module
from app.agent_context.orchestrator import (
    AgentFeedbackOrchestrator,
    OpenClawAgentClient,
    UPSTREAM_SUMMARY_ROLES,
)
from app.agent_context.orchestrator_helpers import (
    build_decider_input_generation,
    build_durable_decider_input_generation,
)
from app.core.settings import settings


MARKET_DATE = date(2026, 12, 4)
ROLES = ['short-term-decider', 'signal-decider']


@pytest.fixture(autouse=True)
def isolated_learning(monkeypatch):
    monkeypatch.setattr(
        orchestrator_module.monitor_learning, 'get_learning_context',
        lambda **kwargs: None,
    )


def request(role, *, close=104, policy=None):
    return AgentFeedbackOrchestrator._build_signal_decider_payload(
        item={
            'symbol': '005930',
            'market_date': MARKET_DATE.isoformat(),
            'price_context': {
                'trade_date': MARKET_DATE.isoformat(),
                'open_price': 100,
                'close_price': close,
            },
        },
        market_date=MARKET_DATE,
        request_run_id='entry-pattern-test',
        market_context={},
        upstream_summaries={},
        upstream_traceability={},
        signal_decider_policy=policy or {},
        agent_name=role,
        source_knowledge_cutoff_at='2026-12-04T15:55:00+00:00',
    )


@pytest.mark.parametrize('role', ROLES)
def test_request_applies_its_own_signed_source_condition_without_execution_authority(role):
    original_policy = {'execution_gate': {'status': 'failed'}}
    payload = request(role, policy=original_policy)

    context = payload['signal_decider_policy']['entry_pattern_policy']

    assert context['role'] == role
    assert context['use'] == 'active_price_planning'
    assert context['authority'] == 'advisory_only'
    assert context['source_price_facts']['signed_intraday_change_pct'] == 4
    assert context['source_condition']['matched'] is (role == 'short-term-decider')
    assert payload['signal_decider_policy']['execution_gate'] == {'status': 'failed'}
    assert original_policy == {'execution_gate': {'status': 'failed'}}


@pytest.mark.parametrize('role', ROLES)
@pytest.mark.parametrize('compact', [False, True])
def test_full_and_compact_prompts_use_exact_pattern_facts_in_existing_output_schema(monkeypatch, role, compact):
    monkeypatch.setattr(settings, 'openclaw_agent_max_prompt_chars', 60000 if compact else 0)
    payload = request(role)
    if compact:
        payload['supporting_evidence'] = ['source detail ' * 100] * 100
    spec = next(spec for spec in orchestrator_module.DISPATCH_SPECS if spec.role == role)

    message = OpenClawAgentClient()._build_batch_message(
        spec=spec, market_date=MARKET_DATE, batch_items=[payload], request_marker='entry-pattern-test',
    )

    assert 'Actively assess signal_decider_policy.entry_pattern_policy' in message
    rendered = json.loads(message.split('Assigned batch payload:\n', 1)[1])[0]
    assert rendered['signal_decider_policy']['entry_pattern_policy'] == payload['signal_decider_policy']['entry_pattern_policy']
    assert ('JSON example:' not in message) == compact


@pytest.mark.parametrize('role', ROLES)
def test_policy_facts_are_stable_and_bound_to_both_request_generations(role):
    original = request(role)
    repeated = request(role)
    changed = request(role, close=105)

    for name in ('decision_input_generation', 'durable_decision_input_generation'):
        assert original[name] == repeated[name]
        assert original[name]['policy_context_fingerprint'] != changed[name]['policy_context_fingerprint']


@pytest.mark.parametrize('role', ROLES)
@pytest.mark.parametrize('legacy', [False, True])
def test_persisted_feedback_revalidates_the_dispatched_pattern_and_preserves_legacy_absence(monkeypatch, role, legacy):
    criteria = {'schema_version': 'signal_decider_performance_criteria_v1', 'status': 'unavailable'}
    policy = {'performance_criteria': criteria} if role == 'signal-decider' else {}
    payload = request(role, policy=policy)
    if legacy:
        payload['signal_decider_policy'].pop('entry_pattern_policy', None)
    else:
        payload['signal_decider_policy']['market_analyst'] = {'advisory_only': True, 'regime': 'neutral'}
        payload['signal_decider_policy']['financial_context'] = {
            'authority': 'advisory_only', 'cash_flow': {'conversion': 0.6},
        }
    source = {'symbol': payload['symbol'], **payload['symbol_day_context']}
    summaries = {name: {'role': name, 'summary': 'source evidence'} for name in UPSTREAM_SUMMARY_ROLES}
    traces = {name: {'source': 'persisted_feedback', 'run_id': 'upstream-test'} for name in UPSTREAM_SUMMARY_ROLES}
    payload['upstream_summaries'] = summaries
    payload['upstream_traceability'] = traces
    inputs = {
        'source_context': source,
        'policy_context': payload['signal_decider_policy'],
        'previous_decision_context': {},
        'upstream_summaries': summaries,
        'upstream_traceability': traces,
    }
    cutoff = '2026-12-04T15:55:00+00:00'
    payload['decision_input_generation'] = build_decider_input_generation(**inputs, market_context={})
    payload['durable_decision_input_generation'] = build_durable_decider_input_generation(
        **inputs, source_knowledge_cutoff_at=cutoff,
    )
    payload['decision_input_generation_fence'] = {'enforcement': 'required'}
    payload['source_revalidation_request'] = {
        'source_context_scope_symbols': ['005930'],
        'eligibility_scope_symbols': ['005930'],
        'knowledge_cutoff_at': cutoff,
    }
    snapshot = SimpleNamespace(
        id=1, request_payload=payload, response_payload={'preferred_action': 'wait'},
        decision_run_id='entry-pattern-test', agent_name=role, symbol='005930',
        decision_action='wait', next_day_open_action='wait',
    )
    monkeypatch.setattr(
        orchestrator_module.agent_context_read_service, 'get_symbol_day_context',
        lambda **kwargs: {'items': [deepcopy(source)]},
    )
    monkeypatch.setattr(
        orchestrator_module, '_split_requested_symbols_by_agent_feedback_eligibility_with_diagnostics',
        lambda **kwargs: (['005930'], [], {'records_by_symbol': {}}),
    )
    monkeypatch.setattr(orchestrator_module.runtime_feedback_state_store, 'get_run', lambda *args, **kwargs: None)
    monkeypatch.setattr(
        orchestrator_module.agent_context_reuse_service, 'build_latest_decisions',
        lambda **kwargs: {
            '005930': {
                name: SimpleNamespace(
                    should_dispatch=False,
                    latest_feedback={'run_id': 'upstream-test', 'feedback_payload': summaries[name]},
                ) for name in kwargs['roles'] if name in summaries
            },
        },
    )
    monkeypatch.setattr(orchestrator_module.signal_decider_loop_service, 'get_active_policy_context', lambda: {})
    monkeypatch.setattr(
        orchestrator_module.signal_decider_weekly_learning_service, 'get_latest_performance_criteria',
        lambda **kwargs: deepcopy(criteria),
    )
    monkeypatch.setattr(orchestrator_module, 'list_external_news_items', lambda **kwargs: [])
    monkeypatch.setattr(
        orchestrator_module.agent_context_read_service.disclosure_repository,
        'list_recent_events_by_stock_codes', lambda **kwargs: {},
    )
    service = AgentFeedbackOrchestrator()

    unchanged = service.revalidate_persisted_decider_snapshots(market_date=MARKET_DATE, snapshots=[snapshot])

    assert unchanged['valid_snapshot_ids'] == [1], unchanged['validations']
    if not legacy:
        # Frozen, optional facts are bound to this request. Changing them invalidates the fingerprint.
        advice = payload['signal_decider_policy']['market_analyst']
        advice['regime'] = 'risk_off'
        altered = service.revalidate_persisted_decider_snapshots(market_date=MARKET_DATE, snapshots=[snapshot])
        assert altered['invalid_snapshot_ids'] == [1]
        advice['regime'] = 'neutral'
        cash = payload['signal_decider_policy']['financial_context']['cash_flow']
        cash['conversion'] = 0.9
        altered = service.revalidate_persisted_decider_snapshots(market_date=MARKET_DATE, snapshots=[snapshot])
        assert altered['invalid_snapshot_ids'] == [1]
        cash['conversion'] = 0.6
        payload['signal_decider_policy']['entry_pattern_policy']['source_condition']['min_pct'] = -2
        for name, builder in [
            ('decision_input_generation', build_decider_input_generation),
            ('durable_decision_input_generation', build_durable_decider_input_generation),
        ]:
            extra = {'market_context': {}} if name == 'decision_input_generation' else {'source_knowledge_cutoff_at': cutoff}
            payload[name] = builder(**inputs, **extra)
        changed = service.revalidate_persisted_decider_snapshots(market_date=MARKET_DATE, snapshots=[snapshot])
        assert changed['invalid_snapshot_ids'] == [1]
        assert 'policy_context_changed' in {
            reason['code'] for reason in changed['validations'][0]['details']['reasons']
        }
