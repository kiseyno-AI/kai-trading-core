from decimal import Decimal
from copy import deepcopy

import pytest

from app.orders.core_quantity_sizing import calculate_core_quantity_targets


def candidate(key, symbol, multiplier):
    return {
        'core_plan_item_id': key, 'symbol': symbol, 'decision_agent_name': 'signal-decider',
        'trigger_price': '100', 'chase_limit_price': '100', 'target_price': '130',
        'stop_loss_price': '95', 'confidence_score_10': '10', 'price_contract_digest': 'a' * 64,
        'holding_horizon_sessions': 5,
        'entry_expectancy': {
            'schema_version': 'entry_expectancy_v1', 'status': 'available',
            'decision_agent_name': 'signal-decider', 'holding_horizon_sessions': 5,
            'price_contract_digest': 'a' * 64, 'round_trip_cost_bps': '50',
            'p_target_first': 0.8 if multiplier > 1 else 0.01,
            'p_stop_first': 0.1 if multiplier > 1 else 0.98,
            'p_timeout': 0.1 if multiplier > 1 else 0.01,
            'expected_net_return_pct': 23 if multiplier > 1 else -5.1,
            'allocation_multiplier': multiplier,
        },
    }


def test_probabilistic_edge_changes_cash_allocation_with_equal_price_plans():
    rows = calculate_core_quantity_targets(
        [candidate(1, '005930', 1.5), candidate(2, '000660', 0.5)],
        account_equity_krw=Decimal('1000000'), available_cash_krw=Decimal('10000'),
    )
    assert [row['target_quantity'] for row in rows] == [75, 25]
    assert rows[0]['audit']['net_expected_return_pct'] == '23'
    assert rows[1]['audit']['net_expected_return_pct'] == '-5.1'
    assert rows[0]['audit']['net_expected_return_basis'] == 'probability_weighted_outcomes'


@pytest.mark.parametrize('portfolio_risk,expected_shares', [(None, 50), ('1000', 49)])
def test_uniformly_weak_expectancy_retains_cash_after_residual_allocation(portfolio_risk, expected_shares):
    rows = calculate_core_quantity_targets(
        [candidate(1, '005930', 0.5), candidate(2, '000660', 0.5)],
        account_equity_krw='1000000', available_cash_krw='10000',
        available_portfolio_risk_krw=portfolio_risk,
    )
    assert sum(row['additional_buy_quantity'] for row in rows) == expected_shares
    assert all(row['audit']['expectancy_budget_utilization'] == '0.5' for row in rows)


@pytest.mark.parametrize('bad_field,bad_value', [
    ('allocation_multiplier', 'NaN'), ('allocation_multiplier', 99),
    ('price_contract_digest', 'b' * 64), ('decision_agent_name', 'short-term-decider'),
    ('round_trip_cost_bps', 0), ('p_target_first', 2),
    ('holding_horizon_sessions', None),
])
def test_invalid_forecast_material_preserves_existing_allocation(bad_field, bad_value):
    source = candidate(1, '005930', 1.5)
    source['entry_expectancy'][bad_field] = bad_value
    before = deepcopy(source)
    rows = calculate_core_quantity_targets(
        [source, candidate(2, '000660', 1.0)],
        account_equity_krw='1000000', available_cash_krw='10000',
    )
    assert [row['target_quantity'] for row in rows] == [50, 50]
    assert source == before
    assert rows[0]['audit']['entry_expectancy']['status'] == 'ignored_invalid'


def test_insufficient_evidence_never_blocks_or_sells_existing_fills():
    source = candidate(1, '005930', 0.5)
    source.update(filled_quantity=20)
    source['entry_expectancy'].update(status='unavailable', allocation_multiplier=0.5)
    row = calculate_core_quantity_targets(
        [source], account_equity_krw='1000000', available_cash_krw='0',
    )[0]
    assert row['target_quantity'] == 20
    assert row['additional_buy_quantity'] == 0


def test_matching_missing_horizons_cannot_authorize_a_forecast():
    source = candidate(1, '005930', 1.5)
    source.pop('holding_horizon_sessions')
    source['entry_expectancy'].pop('holding_horizon_sessions')
    row = calculate_core_quantity_targets(
        [source], account_equity_krw='1000000', available_cash_krw='10000',
    )[0]
    assert row['audit']['entry_expectancy']['status'] == 'ignored_invalid'
    assert row['audit']['net_expected_return_basis'] == 'target_upside_less_cost'
