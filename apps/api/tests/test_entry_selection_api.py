from copy import deepcopy
from datetime import date, datetime, timezone
from decimal import Decimal

import pytest

from app.agent_context.signal_decider_loop_service import (
    SignalDeciderDecisionSnapshotRecord,
    SignalDeciderLoopService,
)


def decision_snapshot(**overrides):
    values = {
        'id': 1,
        'feedback_id': 11,
        'market_date': date(2026, 12, 4),
        'symbol': '016090',
        'agent_name': 'signal-decider',
        'agent_version': 'test',
        'decision_run_id': 'stored-decider-run',
        'feedback_received_at': datetime(2026, 12, 4, 8, tzinfo=timezone.utc),
        'policy_version': 'signal_decider_policy_v1',
        'decision_action': 'wait',
        'preferred_action': 'wait',
        'next_day_open_action': 'wait',
        'entry_price_basis': 'trigger_limit',
        'target_price': 1750,
        'expected_return_pct': None,
        'stop_loss_price': 1576,
        'suggested_holding_period': '1-5 trading days',
        'confidence_score_10': Decimal('4.6'),
        'conviction_score_10': Decimal('5'),
        'thesis_summary': 'Watch the stored trigger and chase cap.',
        'supporting_evidence_payload': [],
        'decision_risks_payload': [],
        'invalidation_conditions_payload': [],
        'data_quality_warnings_payload': [],
        'specialist_disagreement_payload': [],
        'traceability_payload': {'schema_version': 'signal_decider_trace_v2'},
        'input_feature_snapshot_payload': {'technical': {}},
        'request_payload': {'symbol_day_context': {'price_context': {
            'trade_date': '2026-12-04', 'open_price': 1576, 'close_price': 1685,
        }}},
        'response_payload': {
            'preferred_action': 'wait',
            'next_day_open_action': 'wait',
            'confidence_score_10': 4.6,
            'trigger_price': 1610,
            'chase_limit_price': 1620,
            'target_price': 1750,
            'stop_loss_price': 1576,
        },
        'response_summary_payload': {},
        'created_at': datetime(2026, 12, 4, 8, tzinfo=timezone.utc),
        'updated_at': datetime(2026, 12, 4, 8, tzinfo=timezone.utc),
    }
    values.update(overrides)
    values['response_payload'] = {
        **values['response_payload'],
        'preferred_action': values['preferred_action'],
        'next_day_open_action': values['next_day_open_action'],
        'confidence_score_10': float(values['confidence_score_10']),
    }
    return SignalDeciderDecisionSnapshotRecord(**values)


class StoredDecisionRepository:
    def __init__(self, snapshot):
        self.snapshot = snapshot

    def list_decision_snapshots(self, *, offset=0, **_kwargs):
        return [] if offset else [self.snapshot]

    def list_evaluations(self, **_kwargs):
        return []


def test_public_decision_read_separates_entry_score_from_immutable_model_confidence():
    snapshot = decision_snapshot()
    original = deepcopy(snapshot)
    service = SignalDeciderLoopService(repository=StoredDecisionRepository(snapshot))

    result = service.list_decisions(market_date='2026-12-04')

    item = result['items'][0]
    assert item['decision']['confidence_score_10'] == 4.6
    assert item['decision']['model_confidence_score_10'] == 4.6
    assert item['decision']['entry_score_10'] == pytest.approx(7.024378913613376)
    assert item['decision']['action'] == 'wait'
    assert item['entry_selection']['schema_version'] == 'entry_selection_v1'
    assert item['entry_selection']['status'] == 'matched'
    assert item['entry_selection']['model_confidence_score_10'] == 4.6
    assert item['entry_selection']['evidence']['calibrated_probability'] is False
    assert snapshot == original


def test_public_decision_read_does_not_substitute_high_model_confidence_for_unmatched_wait():
    snapshot = decision_snapshot(
        confidence_score_10=Decimal('9.4'),
        request_payload={'symbol_day_context': {'price_context': {
            'trade_date': '2026-12-04', 'open_price': 1650, 'close_price': 1685,
        }}},
    )
    service = SignalDeciderLoopService(repository=StoredDecisionRepository(snapshot))

    item = service.list_decisions(market_date='2026-12-04')['items'][0]

    assert item['decision']['confidence_score_10'] == 9.4
    assert item['decision']['entry_score_10'] is None
    assert item['entry_selection']['applied'] is True
    assert item['entry_selection']['status'] == 'not_matched'
    assert item['entry_selection']['reason'] == 'entry_pattern_not_matched'


@pytest.mark.parametrize('overrides', [
    {'market_date': date(2026, 12, 3)},
    {'decision_action': 'buy', 'preferred_action': 'buy', 'next_day_open_action': 'buy'},
])
def test_public_decision_read_preserves_model_score_outside_wait_selection(overrides):
    snapshot = decision_snapshot(**overrides)
    service = SignalDeciderLoopService(repository=StoredDecisionRepository(snapshot))

    item = service.list_decisions(market_date=snapshot.market_date)['items'][0]

    assert item['decision']['confidence_score_10'] == 4.6
    assert item['decision']['entry_score_10'] == 4.6
    assert item['entry_selection']['applied'] is False
    assert item['entry_selection']['status'] == 'model_only'
    assert item['entry_selection']['score_basis'] == 'model_confidence'


def test_current_decision_read_separates_authoritative_confidence_from_shadow_payoff():
    snapshot = decision_snapshot(
        market_date=date(2026, 12, 18), confidence_score_10=Decimal('4.6'),
        request_payload={'symbol_day_context': {'price_context': {
            'trade_date': '2026-12-18', 'open_price': 1576, 'close_price': 1685,
        }}},
    )
    service = SignalDeciderLoopService(repository=StoredDecisionRepository(snapshot))
    item = service.list_decisions(market_date='2026-12-18')['items'][0]
    assert item['decision']['confidence_score_10'] == item['decision']['entry_score_10'] == 4.6
    assert item['entry_selection']['pattern_matched'] is True
    assert item['entry_selection']['shadow_score_10'] > 6
    assert item['entry_selection']['score_basis'] == 'model_confidence'
