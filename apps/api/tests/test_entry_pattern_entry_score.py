from datetime import date
from decimal import Decimal
from types import SimpleNamespace

import pytest

from app.orders.entry_pattern_entry_score import resolve_snapshot_entry_selection


def snapshot(*, role='signal-decider', action='wait', model_score='4.6', open_price=1576, close_price=1685):
    return SimpleNamespace(
        id=1, agent_name=role, symbol='016090', market_date=date(2026, 12, 4),
        decision_action=action, next_day_open_action=action, preferred_action=action,
        entry_price_basis='trigger_limit', confidence_score_10=Decimal(model_score),
        target_price=1750, stop_loss_price=1576, traceability_payload={},
        response_payload={
            'preferred_action': action,
            'tactical_action': 'watch_for_trigger' if role == 'short-term-decider' else None,
            'trigger_price': 1610, 'chase_limit_price': 1620,
            'target_price': 1750, 'stop_loss_price': 1576,
        },
        request_payload={'symbol_day_context': {'price_context': {
            'trade_date': '2026-12-04', 'open_price': open_price, 'close_price': close_price,
        }}},
    )


def test_complete_signal_wait_uses_realized_profit_share_without_rewriting_model_confidence():
    original = snapshot()

    selection = resolve_snapshot_entry_selection(original)

    assert selection['applied'] is True
    assert selection['status'] == 'matched'
    assert selection['entry_score_10'] == pytest.approx(7.024378913613376)
    assert selection['model_confidence_score_10'] == 4.6
    assert selection['trigger_direction'] == 'at_or_below'
    assert selection['price_contract']['worst_entry_price'] == 1610
    assert selection['evidence']['round_trip_cost_bps'] == 200
    assert selection['evidence']['calibrated_probability'] is False
    assert original.confidence_score_10 == Decimal('4.6')


def test_weaker_short_pattern_does_not_inherit_high_model_score_as_a_fallback():
    value = snapshot(role='short-term-decider', model_score='9', open_price=1650, close_price=1685)
    result = resolve_snapshot_entry_selection(value)
    assert result['status'] == 'matched'
    assert result['entry_score_10'] == pytest.approx(4.726277147184443)
    assert result['entry_score_10'] < 6
    assert result['model_confidence_score_10'] == 9


@pytest.mark.parametrize('action', ['reject', 'avoid_chase'])
def test_non_wait_decisions_never_gain_pattern_score(action):
    result = resolve_snapshot_entry_selection(snapshot(action=action, model_score='9'))
    assert result['applied'] is False
    assert result['entry_score_10'] is None


def test_ordinary_buy_retains_original_model_score():
    original = snapshot(action='buy', model_score='4.6')
    original.entry_price_basis = 'next_open'
    result = resolve_snapshot_entry_selection(original)
    assert result['applied'] is False
    assert result['entry_score_10'] == 4.6


def test_unmatched_high_model_score_is_not_an_or_fallback():
    original = snapshot(model_score='9', open_price=1650, close_price=1685)
    original.request_payload['signal_decider_policy'] = {'entry_pattern_policy': {'source_condition': {'matched': True}}}
    original.response_payload['entry_score_10'] = 10
    result = resolve_snapshot_entry_selection(original)
    assert result['applied'] is True
    assert result['status'] == 'not_matched'
    assert result['entry_score_10'] is None


@pytest.mark.parametrize('field,value', [
    ('open_price', 0), ('close_price', -1), ('open_price', True),
    ('close_price', float('nan')), ('trade_date', '2026-12-03'),
])
def test_unverified_source_prices_cannot_promote_a_wait(field, value):
    original = snapshot()
    original.request_payload['symbol_day_context']['price_context'][field] = value
    result = resolve_snapshot_entry_selection(original)
    assert result['applied'] is True
    assert result['status'] == 'unavailable'
    assert result['entry_score_10'] is None


@pytest.mark.parametrize('field,value', [
    ('trigger_price', 0), ('chase_limit_price', 1600), ('target_price', 1615),
    ('stop_loss_price', -1), ('trigger_price', float('inf')),
])
def test_incomplete_or_incoherent_prices_never_receive_entry_authority(field, value):
    original = snapshot()
    if field in {'target_price', 'stop_loss_price'}:
        setattr(original, field, value)
    else:
        original.response_payload[field] = value
    result = resolve_snapshot_entry_selection(original)
    assert result['entry_score_10'] is None
    assert result['status'] == 'unavailable'


def test_signal_reward_risk_uses_canonical_below_direction_and_inclusive_floor():
    original = snapshot(open_price=100, close_price=106)
    original.target_price, original.stop_loss_price = 106, 100
    original.response_payload.update(trigger_price=102, chase_limit_price=103)
    result = resolve_snapshot_entry_selection(original)
    assert result['status'] == 'matched'
    assert result['price_contract']['gross_reward_risk'] == 2
    original.target_price = 105
    assert resolve_snapshot_entry_selection(original)['status'] == 'not_matched'


def test_policy_is_not_applied_before_its_known_research_cutoff():
    original = snapshot(model_score='8')
    original.market_date = date(2026, 12, 3)
    result = resolve_snapshot_entry_selection(original)
    assert result['applied'] is False
    assert result['entry_score_10'] == 8


def test_invalid_model_confidence_cannot_be_repaired_by_pattern():
    original = snapshot()
    original.confidence_score_10 = float('nan')
    result = resolve_snapshot_entry_selection(original)
    assert result['entry_score_10'] is None
    assert result['reason'] == 'invalid_model_score'


def test_non_krx_identity_cannot_gain_entry_score():
    original = snapshot()
    original.symbol = 'AAPL'
    result = resolve_snapshot_entry_selection(original)
    assert result['entry_score_10'] is None


@pytest.mark.parametrize('role', ['signal-decider', 'short-term-decider'])
@pytest.mark.parametrize('basis', ['next_open', 'trigger_limit'])
def test_non_krx_buy_keeps_existing_model_score_path(role, basis):
    original = snapshot(role=role, action='buy', model_score='7.2')
    original.symbol = 'AAPL'
    original.entry_price_basis = basis

    result = resolve_snapshot_entry_selection(original)

    assert result['status'] == 'model_only'
    assert result['applied'] is False
    assert result['entry_score_10'] == 7.2
