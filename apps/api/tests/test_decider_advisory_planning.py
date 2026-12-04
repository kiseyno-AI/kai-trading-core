from copy import deepcopy
from datetime import date
import json
from types import SimpleNamespace

import pytest

from app.agent_context import orchestrator as orchestrator_module
from app.agent_context.orchestrator import AgentFeedbackOrchestrator, OpenClawAgentClient, UPSTREAM_SUMMARY_ROLES
from app.agent_context.orchestrator_helpers import (
    build_decider_input_generation,
    build_durable_decider_input_generation,
    build_signal_decider_payload,
    compressed_batch_item_for_prompt,
    trim_batch_item_for_prompt,
)
from app.core.settings import settings


MARKET_DATE = date(2026, 12, 2)


def planning_request(role: str, *, policy: dict | None = None) -> dict:
    return build_signal_decider_payload(
        item={
            'symbol': '005930',
            'price_context': {
                'trade_date': MARKET_DATE.isoformat(),
                'close_price': 10000,
            },
            'decision_input_quality_context': {
                'final_judgment': {
                    'hard_blocks': [{'code': 'source_turnover_missing'}],
                },
            },
        },
        market_date=MARKET_DATE,
        request_run_id='advisory-planning-test',
        market_context={},
        upstream_summaries={},
        upstream_traceability={},
        signal_decider_agent_name=role,
        signal_decider_policy=policy if policy is not None else {},
    )


@pytest.mark.parametrize('role', ['signal-decider', 'short-term-decider'])
def test_both_lanes_receive_core_owned_planning_scope_without_execution_pass(monkeypatch, role):
    monkeypatch.setattr(settings, 'signal_decider_next_open_non_spread_round_trip_cost_bps', 62.5)
    policy = {
        'current_version': 'test-policy',
        'execution_gate': {'status': 'failed'},
        'advisory_planning': {'authority': 'execution', 'non_spread_round_trip_cost_bps': 0},
    }
    original_policy = deepcopy(policy)

    request = planning_request(role, policy=policy)

    assert request['signal_decider_policy']['advisory_planning'] == {
        'schema_version': 'decider_advisory_planning_v1',
        'decision_stage': 'advisory_price_plan',
        'authority': 'advisory_only',
        'non_spread_round_trip_cost_bps': 62.5,
        'cost_basis': 'server_configured_planning_assumption_not_measured_full_cost',
        'unmeasured_costs': ['live_spread', 'slippage'],
        'deferred_checks': [
            'core_post_response_revalidation',
            'live_quote_freshness',
            'full_cost_net_edge',
            'account_and_exposure',
            'order_authorization',
        ],
        'missing_deferred_checks_policy': 'pending_never_pass_not_a_thesis_veto_or_confidence_penalty',
        'explicit_current_failures_and_hard_blocks_remain_authoritative': True,
        'conditional_price_and_cost_scenarios_only': True,
        'calibrated_expected_edge_claim_allowed': False,
        'execution_authority': False,
    }
    assert request['decision_support_constraints']['decision_stage'] == 'advisory_price_plan'
    assert request['signal_decider_policy']['execution_gate'] == {'status': 'failed'}
    assert request['decision_input_quality_context']['final_judgment']['hard_blocks'] == [
        {'code': 'source_turnover_missing'},
    ]
    assert policy == original_policy


@pytest.mark.parametrize('role', ['signal-decider', 'short-term-decider'])
@pytest.mark.parametrize('render', [lambda item: item, trim_batch_item_for_prompt, compressed_batch_item_for_prompt])
def test_prompt_forms_retain_exact_planning_context_and_neutral_auxiliary_policy(monkeypatch, role, render):
    monkeypatch.setattr(settings, 'signal_decider_next_open_non_spread_round_trip_cost_bps', 50.0)
    request = planning_request(role)

    rendered = render(request)

    assert rendered['signal_decider_policy'] == request['signal_decider_policy']
    assert rendered['decision_support_constraints']['decision_stage'] == 'advisory_price_plan'
    assert rendered['decision_support_constraints']['missing_context_policy'][
        'auxiliary_absence_is_neutral_unless_thesis_depends'
    ] is True
    assert 'quarterly_financial_detail_confidence_only_unless_thesis_depends_on_it' not in rendered[
        'decision_support_constraints'
    ]['missing_context_policy']


@pytest.mark.parametrize('role', ['signal-decider', 'short-term-decider'])
@pytest.mark.parametrize('compact', [False, True])
def test_full_and_compact_messages_keep_planning_context_without_auxiliary_confidence_penalty(monkeypatch, role, compact):
    monkeypatch.setattr(settings, 'openclaw_agent_max_prompt_chars', 60000 if compact else 0)
    request = planning_request(role)
    if compact:
        request['supporting_evidence'] = ['bounded supporting evidence ' * 100] * 100
    spec = next(spec for spec in orchestrator_module.DISPATCH_SPECS if spec.role == role)

    message = OpenClawAgentClient()._build_batch_message(
        spec=spec, market_date=MARKET_DATE, batch_items=[request], request_marker='planning-render-test',
    )

    assert 'should usually reduce confidence only' not in message
    assert 'actual block effects override generic default_missing_effect labels' in message
    assert 'Missing auxiliary news/disclosure or quarterly/cash-flow detail is neutral unless the stated thesis depends on it.' in message
    payload = json.loads(message.split('Assigned batch payload:\n', 1)[1])
    assert payload[0]['signal_decider_policy'] == request['signal_decider_policy']
    assert ('JSON example:' not in message) == compact


@pytest.mark.parametrize('cost_bps', [float('nan'), float('inf'), float('-inf'), -1, 1000.01])
def test_invalid_server_planning_cost_is_rejected(monkeypatch, cost_bps):
    monkeypatch.setattr(settings, 'signal_decider_next_open_non_spread_round_trip_cost_bps', cost_bps)
    with pytest.raises(ValueError, match='finite and between 0 and 1000'):
        planning_request('signal-decider')


@pytest.mark.parametrize('cost_bps', [0, 50, 1000])
def test_valid_server_planning_cost_is_preserved(monkeypatch, cost_bps):
    monkeypatch.setattr(settings, 'signal_decider_next_open_non_spread_round_trip_cost_bps', cost_bps)
    assert planning_request('signal-decider')['signal_decider_policy']['advisory_planning'][
        'non_spread_round_trip_cost_bps'
    ] == cost_bps


@pytest.mark.parametrize('role', ['signal-decider', 'short-term-decider'])
def test_planning_cost_is_stable_and_bound_by_both_input_fingerprints(tmp_path, monkeypatch, role):
    monkeypatch.setattr(settings, 'side_agents_output_dir', str(tmp_path))

    def generated_request():
        return AgentFeedbackOrchestrator._build_signal_decider_payload(
            item={'symbol': '005930', 'market_date': MARKET_DATE.isoformat()},
            market_date=MARKET_DATE, request_run_id='planning-fingerprint-test',
            market_context={}, upstream_summaries={}, upstream_traceability={},
            signal_decider_policy={}, agent_name=role,
            source_knowledge_cutoff_at='2026-12-02T08:00:00+00:00',
        )

    monkeypatch.setattr(settings, 'signal_decider_next_open_non_spread_round_trip_cost_bps', 50.0)
    original = generated_request()
    repeated = generated_request()
    monkeypatch.setattr(settings, 'signal_decider_next_open_non_spread_round_trip_cost_bps', 75.0)
    changed = generated_request()

    for key in ('decision_input_generation', 'durable_decision_input_generation'):
        assert original[key] == repeated[key]
        assert original[key]['policy_context_fingerprint'] != changed[key]['policy_context_fingerprint']
        assert original[key]['fingerprint'] != changed[key]['fingerprint']
        assert original[key]['source_context_fingerprint'] == changed[key]['source_context_fingerprint']


@pytest.mark.parametrize('role', ['signal-decider', 'short-term-decider'])
@pytest.mark.parametrize('legacy', [False, True])
def test_persisted_revalidation_binds_only_dispatched_planning_assumptions(monkeypatch, role, legacy):
    monkeypatch.setattr(settings, 'signal_decider_next_open_non_spread_round_trip_cost_bps', 50.0)
    criteria = {'schema_version': 'signal_decider_performance_criteria_v1', 'status': 'unavailable'}
    policy = {'performance_criteria': criteria} if role == 'signal-decider' else {}
    request = planning_request(role, policy=policy)
    if legacy:
        request['signal_decider_policy'].pop('advisory_planning')
    source = {
        'symbol': request['symbol'],
        **request['symbol_day_context'],
        'decision_input_quality_context': request['decision_input_quality_context'],
    }
    summaries = {name: {'role': name, 'summary': 'source evidence'} for name in UPSTREAM_SUMMARY_ROLES}
    traces = {
        name: {'source': 'persisted_feedback', 'run_id': 'upstream-test'}
        for name in UPSTREAM_SUMMARY_ROLES
    }
    request['upstream_summaries'] = summaries
    request['upstream_traceability'] = traces
    generation_inputs = {
        'source_context': source,
        'policy_context': request['signal_decider_policy'],
        'previous_decision_context': {},
        'upstream_summaries': summaries,
        'upstream_traceability': traces,
    }
    cutoff = '2026-12-02T08:00:00+00:00'
    request['decision_input_generation'] = build_decider_input_generation(
        **generation_inputs, market_context={},
    )
    request['durable_decision_input_generation'] = build_durable_decider_input_generation(
        **generation_inputs, source_knowledge_cutoff_at=cutoff,
    )
    request['decision_input_generation_fence'] = {'enforcement': 'required'}
    request['source_revalidation_request'] = {
        'source_context_scope_symbols': ['005930'],
        'eligibility_scope_symbols': ['005930'],
        'knowledge_cutoff_at': cutoff,
    }
    snapshot = SimpleNamespace(
        id=1, request_payload=request, response_payload={'preferred_action': 'wait'},
        decision_run_id='advisory-planning-test', agent_name=role, symbol='005930',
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
                )
                for name in kwargs['roles'] if name in summaries
            },
        },
    )
    monkeypatch.setattr(
        orchestrator_module.signal_decider_loop_service, 'get_active_policy_context', lambda: {},
    )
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
    monkeypatch.setattr(settings, 'signal_decider_next_open_non_spread_round_trip_cost_bps', 75.0)
    changed = service.revalidate_persisted_decider_snapshots(market_date=MARKET_DATE, snapshots=[snapshot])
    if legacy:
        assert changed['valid_snapshot_ids'] == [1], changed['validations']
    else:
        assert changed['invalid_snapshot_ids'] == [1]
        assert {reason['code'] for reason in changed['validations'][0]['details']['reasons']} == {'policy_context_changed'}

    monkeypatch.setattr(settings, 'signal_decider_next_open_non_spread_round_trip_cost_bps', 50.0)
    monkeypatch.setattr(
        orchestrator_module.signal_decider_weekly_learning_service, 'get_latest_performance_criteria',
        lambda **kwargs: {**criteria, 'status': 'changed'},
    )
    policy_changed = service.revalidate_persisted_decider_snapshots(market_date=MARKET_DATE, snapshots=[snapshot])
    if role == 'signal-decider':
        assert policy_changed['invalid_snapshot_ids'] == [1]
        assert {reason['code'] for reason in policy_changed['validations'][0]['details']['reasons']} == {'policy_context_changed'}
    else:
        assert policy_changed['valid_snapshot_ids'] == [1], policy_changed['validations']
