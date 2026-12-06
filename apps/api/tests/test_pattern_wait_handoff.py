from datetime import date
import json
from types import SimpleNamespace

import pytest

from app.core.settings import settings
from app.db_models import SignalDeciderDecisionSnapshot, SignalDeciderExecutionPlanItem
from app.orders.core_quantity_refresh import CoreQuantityRefreshService
from app.orders.exec_integration import (
    EXEC_ENTRY_RISK_CONTEXT_MAX_BYTES,
    SignalDeciderExecIntegrationService,
    SignalDeciderExecPayloadContractError,
    _row_dispatch_revision_fingerprint,
)


def conditional_wait_plan():
    snapshot = SignalDeciderDecisionSnapshot(
        id=1,
        agent_name='signal-decider',
        symbol='005930',
        market_date=date(2026, 12, 4),
        decision_action='wait',
        preferred_action='buy',
        next_day_open_action='wait',
        entry_price_basis='trigger_limit',
        target_price=54_000,
        stop_loss_price=47_000,
        confidence_score_10=6.2,
        conviction_score_10=6.1,
        expected_return_pct=8,
        request_payload={},
        response_payload={
            'next_day_open_action': 'wait',
            'preferred_action': 'buy',
            'trigger_price': 50_500,
            'chase_limit_price': 51_500,
            'target_price': 54_000,
            'stop_loss_price': 47_000,
        },
        traceability_payload={},
        supporting_evidence_payload=[],
        decision_risks_payload=[],
        invalidation_conditions_payload=[],
        data_quality_warnings_payload=[],
    )
    selection = {
        'schema_version': 'entry_selection_v1',
        'policy_version': 'entry_pattern_selection_20261206_v1',
        'entry_score_10': 7.02,
        'model_confidence_score_10': 6.2,
        'score_basis': 'pattern_backed',
        'pattern_id': 'signal_pullback',
        'status': 'qualified',
        'source_facts': {'decision_snapshot_id': 1, 'raw_action': 'wait'},
        'price_contract': {
            'trigger_price': 50_500,
            'chase_limit_price': 51_500,
            'target_price': 54_000,
            'stop_loss_price': 47_000,
        },
        'frozen_aggregate_evidence': {'score_10': 7.02, 'observation_count': 45},
    }
    row = SignalDeciderExecutionPlanItem(
        id=1,
        decision_snapshot_id=1,
        decision_agent_name='signal-decider',
        symbol='005930',
        source_market_date=date(2026, 12, 4),
        target_trade_date=date(2026, 12, 7),
        account_reference='KIS:test-00',
        account_label='Test',
        broker_name='kis',
        execution_window='next_open',
        policy_version='test',
        planned_side='buy',
        planned_order_type='limit',
        planned_time_in_force='day',
        planned_quantity=None,
        allocation_budget_krw=1_000_000,
        estimated_reference_price=50_500,
        estimated_notional_krw=None,
        eligibility_status='monitor_candidate',
        execution_status='awaiting_trigger',
        validation_payload={'entry_selection': selection},
        traceability_payload={
            'raw_action': 'wait',
            'generic_action': 'monitor_candidate',
            'handoff_intent': 'intraday_watch_buy',
            'handoff_active': True,
            'exec_monitoring_active': True,
            'entry_execution_mode': 'pending_trigger_limit',
            **selection['price_contract'],
        },
        submission_payload={},
    )
    bind_core_quantity(row, snapshot)
    return row, snapshot, selection


def bind_core_quantity(row, snapshot):
    policy = {
        'type': 'core_sized',
        'target_quantity': 7,
        'revision': 1,
        'calculated_at': '2026-12-07T00:00:00+00:00',
        'valid_until': '2026-12-07T02:00:00+00:00',
        'sizing_inputs': {
            'price_contract_digest': CoreQuantityRefreshService._candidate(
                row, snapshot,
            )['price_contract_digest'],
        },
    }
    row.submission_payload = {'core_quantity_sizing': {
        'initial_policy': policy,
        'policy': policy,
        'source_binding': _row_dispatch_revision_fingerprint(row),
    }}


def test_pattern_qualified_wait_handoff_preserves_conditional_entry_and_model_confidence(monkeypatch):
    monkeypatch.setattr(settings, 'signal_decider_exec_runtime_mode', 'mock')
    row, snapshot, selection = conditional_wait_plan()
    service = SignalDeciderExecIntegrationService(client=SimpleNamespace())

    payload, links = service._build_exec_plan_payload(
        rows=[row], snapshots={1: snapshot}, trigger='test_pattern_wait',
    )

    entry, target, stop = payload['items']
    assert entry['intent'] == 'intraday_watch_buy'
    assert entry['handoff_intent'] == 'intraday_watch_buy'
    assert entry['trigger_price'] == 50_500
    assert entry['limit_price'] == 51_500
    assert entry['quantity_policy']['type'] == 'core_sized'
    assert entry['quantity_policy']['target_quantity'] == 7
    risk = entry['risk_context']
    assert risk['trigger_direction'] == 'at_or_below'
    assert risk['entry_execution_mode'] == 'pending_trigger_limit'
    assert risk['entry_selection'] == selection
    assert risk['confidence_score_10'] == 6.2
    assert risk['conviction_score_10'] == 6.1
    assert risk['decider_handoff_context']['decider_output']['confidence_score_10'] == 6.2
    assert entry['raw_action'] == 'wait'
    assert (target['intent'], target['trigger_price']) == ('target_sell', 54_000)
    assert (stop['intent'], stop['trigger_price']) == ('stop_sell', 47_000)
    assert all(item['intent'] != 'next_open_buy' for item in payload['items'])
    assert links[1][0]['intent'] == 'intraday_watch_buy'


def test_pattern_selection_and_trigger_direction_survive_bounded_handoff_projection(monkeypatch):
    monkeypatch.setattr(settings, 'signal_decider_exec_runtime_mode', 'mock')
    row, snapshot, selection = conditional_wait_plan()
    row.validation_payload = {
        **{f'advisory_{i}': 'x' * 2_000 for i in range(50)},
        'entry_selection': selection,
    }
    snapshot.supporting_evidence_payload = ['x' * 2_000 for _ in range(30)]
    bind_core_quantity(row, snapshot)
    service = SignalDeciderExecIntegrationService(client=SimpleNamespace())

    payload, _ = service._build_exec_plan_payload(
        rows=[row], snapshots={1: snapshot}, trigger='test_bounded_pattern_wait',
    )

    risk = payload['items'][0]['risk_context']
    assert 'dispatch_projection' in risk
    assert 'entry_selection' in risk['validation']
    assert risk['entry_selection'] == selection
    assert risk['trigger_direction'] == 'at_or_below'
    assert risk['confidence_score_10'] == 6.2
    assert len(json.dumps(risk, ensure_ascii=False, separators=(',', ':')).encode()) <= EXEC_ENTRY_RISK_CONTEXT_MAX_BYTES


@pytest.mark.parametrize('field,value', [
    ('trigger_price', None),
    ('chase_limit_price', None),
    ('stop_loss_price', -1),
    ('target_price', 50_000),
])
def test_wait_handoff_rejects_missing_or_invalid_geometry_without_market_fallback(monkeypatch, field, value):
    monkeypatch.setattr(settings, 'signal_decider_exec_runtime_mode', 'mock')
    row, snapshot, _ = conditional_wait_plan()
    snapshot.response_payload = {**snapshot.response_payload, field: value}
    if field in {'target_price', 'stop_loss_price'}:
        setattr(snapshot, field, value)
    service = SignalDeciderExecIntegrationService(client=SimpleNamespace())

    with pytest.raises(SignalDeciderExecPayloadContractError, match='invalid_signal_trigger_geometry'):
        service._build_exec_plan_payload(
            rows=[row], snapshots={1: snapshot}, trigger='test_invalid_wait',
        )


def test_wait_handoff_rejects_stale_planned_price_without_market_fallback(monkeypatch):
    monkeypatch.setattr(settings, 'signal_decider_exec_runtime_mode', 'mock')
    row, snapshot, _ = conditional_wait_plan()
    row.traceability_payload = {**row.traceability_payload, 'trigger_price': 50_600}
    service = SignalDeciderExecIntegrationService(client=SimpleNamespace())

    with pytest.raises(SignalDeciderExecPayloadContractError, match='signal_trigger_plan_contract_mismatch:trigger_price'):
        service._build_exec_plan_payload(
            rows=[row], snapshots={1: snapshot}, trigger='test_stale_wait',
        )


@pytest.mark.parametrize('raw_action,entry_basis', [
    ('reject', 'trigger_limit'),
    ('avoid_chase', 'trigger_limit'),
    ('buy', 'next_open'),
    ('wait', 'next_open'),
])
def test_stale_watch_row_cannot_admit_non_trigger_snapshot(monkeypatch, raw_action, entry_basis):
    monkeypatch.setattr(settings, 'signal_decider_exec_runtime_mode', 'mock')
    row, snapshot, _ = conditional_wait_plan()
    snapshot.next_day_open_action = snapshot.decision_action = raw_action
    snapshot.entry_price_basis = entry_basis
    service = SignalDeciderExecIntegrationService(client=SimpleNamespace())

    with pytest.raises(SignalDeciderExecPayloadContractError, match='invalid_signal_trigger_contract'):
        service._build_exec_plan_payload(
            rows=[row], snapshots={1: snapshot}, trigger='test_stale_action',
        )


def test_ordinary_buy_retains_next_open_handoff(monkeypatch):
    monkeypatch.setattr(settings, 'signal_decider_exec_runtime_mode', 'mock')
    row, snapshot, _ = conditional_wait_plan()
    snapshot.next_day_open_action = snapshot.decision_action = 'buy'
    snapshot.entry_price_basis = 'next_open'
    row.planned_order_type = 'market'
    row.eligibility_status = 'eligible'
    row.traceability_payload = {
        **row.traceability_payload,
        'raw_action': 'buy',
        'generic_action': 'buy',
        'handoff_intent': 'next_open_buy',
        'entry_execution_mode': 'next_open_market',
        'exec_monitoring_active': False,
    }
    bind_core_quantity(row, snapshot)
    service = SignalDeciderExecIntegrationService(client=SimpleNamespace())

    payload, _ = service._build_exec_plan_payload(
        rows=[row], snapshots={1: snapshot}, trigger='test_ordinary_buy',
    )

    entry = payload['items'][0]
    assert entry['intent'] == 'next_open_buy'
    assert entry['trigger_price'] is None
    assert entry['limit_price'] is None
    assert entry['quantity_policy']['target_quantity'] == 7


@pytest.mark.parametrize('conditions', [None, [], [' '], 'touch'])
def test_original_buy_retains_required_trigger_conditions(monkeypatch, conditions):
    monkeypatch.setattr(settings, 'signal_decider_exec_runtime_mode', 'mock')
    row, snapshot, _ = conditional_wait_plan()
    snapshot.next_day_open_action = snapshot.decision_action = 'buy'
    snapshot.response_payload = {**snapshot.response_payload, 'trigger_conditions': conditions}
    bind_core_quantity(row, snapshot)
    service = SignalDeciderExecIntegrationService(client=SimpleNamespace())

    with pytest.raises(SignalDeciderExecPayloadContractError, match='invalid_signal_trigger_geometry'):
        service._build_exec_plan_payload(
            rows=[row], snapshots={1: snapshot}, trigger='test_original_buy_conditions',
        )


@pytest.mark.parametrize('tactical_action,direction', [
    ('watch_for_trigger', 'at_or_above'),
    ('scalp_buy_candidate', 'at_or_below'),
])
def test_short_term_handoff_binds_tactical_trigger_direction(monkeypatch, tactical_action, direction):
    monkeypatch.setattr(settings, 'signal_decider_exec_runtime_mode', 'mock')
    row, snapshot, _ = conditional_wait_plan()
    row.decision_agent_name = snapshot.agent_name = 'short-term-decider'
    row.traceability_payload = {
        **row.traceability_payload,
        'raw_action': tactical_action,
        'tactical_action': tactical_action,
        'trigger_direction': 'at_or_below',
    }
    bind_core_quantity(row, snapshot)
    service = SignalDeciderExecIntegrationService(client=SimpleNamespace())

    payload, _ = service._build_exec_plan_payload(
        rows=[row], snapshots={1: snapshot}, trigger='test_short_watch_direction',
    )

    entry = payload['items'][0]
    assert entry['intent'] == 'intraday_watch_buy'
    assert entry['risk_context']['trigger_direction'] == direction
    assert entry['quantity_policy']['type'] == 'core_sized'
