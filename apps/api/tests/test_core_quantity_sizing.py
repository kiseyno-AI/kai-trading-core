from decimal import Decimal

import pytest

from app.orders.core_quantity_sizing import calculate_core_quantity_targets


def candidate(key, symbol, **changes):
    return {
        'core_plan_item_id': key, 'symbol': symbol, 'decision_agent_name': 'signal-decider',
        'trigger_price': '100', 'chase_limit_price': '100', 'target_price': '130',
        'stop_loss_price': '95', 'confidence_score_10': '10', **changes,
    }


def test_expected_reward_and_stop_risk_determine_different_whole_share_allocations():
    result = calculate_core_quantity_targets(
        [candidate(1, '005930'), candidate(2, '000660', target_price='120', stop_loss_price='90')],
        account_equity_krw=Decimal('100000'), available_cash_krw=Decimal('10000'),
    )

    # Net reward/risk weights are 29.5/5 and 19.5/10; cash shares are 7515.92/2484.07.
    assert [row['target_quantity'] for row in result] == [75, 24]
    assert [row['additional_buy_quantity'] for row in result] == [75, 24]
    assert sum(row['target_quantity'] * 100 for row in result) == 9900
    assert result[0]['audit']['sizing_price'] == '100'
    assert result[0]['audit']['net_expected_return_pct'] == '29.5'


def test_decider_roles_remain_independent_and_share_one_symbol_exposure_ceiling():
    result = calculate_core_quantity_targets(
        [candidate(1, '005930'), candidate(2, '005930', decision_agent_name='short-term-decider')],
        account_equity_krw='100000', available_cash_krw='100000',
    )
    assert [row['target_quantity'] for row in result] == [150, 150]
    assert [row['decision_agent_name'] for row in result] == ['signal-decider', 'short-term-decider']
    assert sum(row['additional_buy_quantity'] * 100 for row in result) == 30000


def test_symbol_alias_cannot_bypass_shared_exposure_limit():
    result = calculate_core_quantity_targets(
        [candidate(1, '005930'), candidate(2, '005930 ', decision_agent_name='short-term-decider')],
        account_equity_krw='100000', available_cash_krw='100000',
    )
    assert [row['target_quantity'] for row in result] == [300, 0]
    assert result[1]['audit']['reasons'] == ['invalid_candidate_identity']


def test_reduced_target_preserves_fills_and_reduces_pending_buys_without_a_sell():
    result = calculate_core_quantity_targets(
        [candidate(1, '005930', stop_loss_price='98', filled_quantity=250, pending_buy_quantity=100)],
        account_equity_krw='100000', available_cash_krw='0',
        symbol_exposure_krw={'005930': '25000'},
        reserved_buy_notional_by_symbol={'005930': '10000'},
    )
    assert result[0]['target_quantity'] == 300
    assert result[0]['remaining_buy_quantity'] == 50
    assert result[0]['additional_buy_quantity'] == 0
    assert result[0]['pending_buy_quantity_to_reduce'] == 50


def test_liquidity_cap_is_shared_by_both_decider_lanes_for_one_symbol():
    result = calculate_core_quantity_targets(
        [candidate(1, '005930', max_safe_notional_krw='5000'),
         candidate(2, '005930', decision_agent_name='short-term-decider', max_safe_notional_krw='5000')],
        account_equity_krw='100000', available_cash_krw='100000',
    )
    assert [row['target_quantity'] for row in result] == [25, 25]


def test_zero_liquidity_ceiling_preserves_fills_without_another_buy():
    result = calculate_core_quantity_targets(
        [candidate(1, '005930', max_safe_notional_krw=0, filled_quantity=10, pending_buy_quantity=3),
         candidate(2, '000660')],
        account_equity_krw='100000', available_cash_krw='10000',
        symbol_exposure_krw={'005930': '1000'},
        reserved_buy_notional_by_symbol={'005930': '300'},
    )
    assert result[0]['target_quantity'] == 10
    assert result[0]['additional_buy_quantity'] == 0
    assert result[0]['pending_buy_quantity_to_reduce'] == 3
    assert result[1]['additional_buy_quantity'] > 0


def test_net_cash_is_not_reduced_twice_by_known_broker_reservations():
    result = calculate_core_quantity_targets(
        [candidate(1, '005930', filled_quantity=10, pending_buy_quantity=20)],
        account_equity_krw='100000', available_cash_krw='10000',
        symbol_exposure_krw={'005930': '1000'},
        reserved_buy_notional_by_symbol={'005930': '5000'},
    )
    assert result[0]['target_quantity'] == 130
    assert result[0]['additional_buy_quantity'] == 100


@pytest.mark.parametrize('equity,cash', [(None, '1000'), ('NaN', '1000'), ('10000', None), ('10000', '-1')])
def test_unknown_account_retains_fills_and_does_not_authorize_another_buy(equity, cash):
    result = calculate_core_quantity_targets(
        [candidate(1, '005930', filled_quantity=20, pending_buy_quantity=3)],
        account_equity_krw=equity, available_cash_krw=cash,
    )
    assert result[0]['target_quantity'] == 20
    assert result[0]['remaining_buy_quantity'] == 0
    assert result[0]['additional_buy_quantity'] == 0
    assert 'account_snapshot_unavailable' in result[0]['audit']['reasons']


def test_missing_optional_data_does_not_block_and_valid_volatility_reduces_risk_quantity():
    base = calculate_core_quantity_targets(
        [candidate(1, '005930')], account_equity_krw='100000', available_cash_krw='100000',
    )[0]
    volatile = calculate_core_quantity_targets(
        [candidate(1, '005930', atr_pct_14='20')],
        account_equity_krw='100000', available_cash_krw='100000',
    )[0]
    assert base['target_quantity'] == 300
    assert volatile['target_quantity'] == 75
    invalid_optional = calculate_core_quantity_targets(
        [candidate(1, '005930', atr_pct_14='NaN', max_safe_notional_krw='bad')],
        account_equity_krw='100000', available_cash_krw='100000',
    )[0]
    assert invalid_optional['target_quantity'] == 300
    assert invalid_optional['audit']['warnings'] == ['invalid_volatility_ignored', 'invalid_liquidity_cap_ignored']


def test_unusable_candidate_does_not_block_other_role_and_low_score_remains_observation_only():
    result = calculate_core_quantity_targets(
        [candidate(1, '005930', target_price=None),
         candidate(2, '000660', confidence_score_10='5.9'),
         candidate(3, '035420', decision_agent_name='short-term-decider')],
        account_equity_krw='100000', available_cash_krw='350',
    )
    assert [row['target_quantity'] for row in result] == [0, 0, 3]
    assert result[1]['audit']['reasons'] == ['observation_only_confidence']


def test_explicit_entry_scores_weight_cash_independently_of_model_confidence():
    rows = calculate_core_quantity_targets(
        [candidate(1, '005930', entry_score_10=10, confidence_score_10=1),
         candidate(2, '000660', entry_score_10=5, confidence_score_10=10)],
        account_equity_krw='100000', available_cash_krw='15000', min_entry_score_10=5,
    )
    assert [row['target_quantity'] for row in rows] == [100, 50]


@pytest.mark.parametrize('score', [None, 0, False, -1, 11, 'NaN', 'Infinity', 'bad'])
def test_unusable_entry_score_never_falls_back_to_model_confidence_or_gets_residuals(score):
    blocked, valid = calculate_core_quantity_targets(
        [candidate(1, '005930', entry_score_10=score, filled_quantity=2, pending_buy_quantity=1),
         candidate(2, '000660', entry_score_10=5, confidence_score_10=0)],
        account_equity_krw='100000', available_cash_krw='10000', available_portfolio_risk_krw='11',
        min_entry_score_10=0,
    )

    assert blocked['target_quantity'] == 2
    assert blocked['pending_buy_quantity_to_reduce'] == 1
    assert valid['additional_buy_quantity'] == 1


@pytest.mark.parametrize('minimum', [None, True, -1, 11, 'NaN', 'Infinity', 'bad'])
def test_invalid_score_floor_rejects_sizing(minimum):
    with pytest.raises(ValueError, match='Invalid Core quantity sizing limits'):
        calculate_core_quantity_targets(
            [candidate(1, '005930')], account_equity_krw='100000', available_cash_krw='10000',
            min_entry_score_10=minimum,
        )


def test_supplied_return_cannot_inflate_geometry_and_inputs_are_not_mutated():
    source = candidate(1, '005930', expected_return_pct='999')
    before = dict(source)
    result = calculate_core_quantity_targets(
        [source], account_equity_krw='100000', available_cash_krw='100000',
    )
    assert source == before
    assert result[0]['audit']['net_expected_return_pct'] == '29.5'


def test_exposure_cap_never_sells_existing_fills_when_account_has_shrunk():
    result = calculate_core_quantity_targets(
        [candidate(1, '005930', filled_quantity=400, pending_buy_quantity=20)],
        account_equity_krw='100000', available_cash_krw='50000',
        symbol_exposure_krw={'005930': '40000'},
    )[0]
    assert result['target_quantity'] == 400
    assert result['additional_buy_quantity'] == 0
    assert result['pending_buy_quantity_to_reduce'] == 20
    assert result['audit']['held_quantity_preserved'] is True


def test_active_exec_absolute_symbol_cap_limits_large_wallet_without_a_fixed_minimum():
    result = calculate_core_quantity_targets(
        [candidate(1, '005930')], account_equity_krw='100000000', available_cash_krw='100000000',
        max_symbol_notional_krw='3000000',
    )[0]
    assert result['target_quantity'] == 30000
    assert result['audit']['max_symbol_notional_krw'] == '3000000'


def test_total_budget_counts_lifetime_fills_and_pending_instead_of_regranting_it_each_refresh():
    result = calculate_core_quantity_targets(
        [candidate(1, '005930', filled_quantity=10000, pending_buy_quantity=5000),
         candidate(2, '000660', filled_quantity=20000, pending_buy_quantity=10000)],
        account_equity_krw='100000000', available_cash_krw='100000000',
        max_total_buy_notional_krw='9000000',
    )
    assert [row['target_quantity'] for row in result] == [37500, 52500]
    assert sum(row['target_quantity'] * 100 for row in result) == 9000000
    exhausted = calculate_core_quantity_targets(
        [candidate(1, '005930', filled_quantity=45000), candidate(2, '000660', filled_quantity=45000)],
        account_equity_krw='100000000', available_cash_krw='100000000',
        max_total_buy_notional_krw='9000000',
    )
    assert [row['target_quantity'] for row in exhausted] == [45000, 45000]
    assert sum(row['additional_buy_quantity'] for row in exhausted) == 0


def test_closed_entry_family_keeps_lifetime_fills_in_total_budget_and_never_reenters():
    result = calculate_core_quantity_targets(
        [candidate(1, '005930', entry_closed=True, filled_quantity=90000), candidate(2, '000660')],
        account_equity_krw='100000000', available_cash_krw='100000000',
        max_total_buy_notional_krw='9000000',
    )
    assert [row['target_quantity'] for row in result] == [90000, 0]
    assert sum(row['additional_buy_quantity'] for row in result) == 0
    assert 'entry_family_closed' in result[0]['audit']['reasons']


def test_portfolio_budget_reserves_configured_cost_for_each_additional_share():
    result = calculate_core_quantity_targets(
        [candidate(1, '005930')], account_equity_krw='100000', available_cash_krw='10000',
        available_portfolio_risk_krw='10000',
    )[0]

    assert result['target_quantity'] == 99
    assert result['additional_buy_quantity'] == 99
    assert Decimal(result['audit']['additional_cash_committed_krw']) == Decimal('9949.5')
    assert Decimal(result['audit']['additional_portfolio_risk_krw']) == Decimal('544.5')


def test_portfolio_headroom_reserves_pending_risk_without_charging_held_fills_twice():
    result = calculate_core_quantity_targets(
        [candidate(1, '005930', filled_quantity=10, pending_buy_quantity=20)],
        account_equity_krw='100000', available_cash_krw='10000',
        symbol_exposure_krw={'005930': '1000'},
        reserved_buy_notional_by_symbol={'005930': '2000'},
        available_portfolio_risk_krw='132',
    )[0]

    assert result['target_quantity'] == 34
    assert result['additional_buy_quantity'] == 4
    assert Decimal(result['audit']['pending_portfolio_risk_krw']) == Decimal('110')
    assert Decimal(result['audit']['portfolio_risk_headroom_krw']) == Decimal('22')


def test_capped_candidate_releases_unused_allocation_to_an_eligible_candidate():
    result = calculate_core_quantity_targets(
        [candidate(1, '005930', max_safe_notional_krw='1000'), candidate(2, '000660')],
        account_equity_krw='100000', available_cash_krw='10000',
        available_portfolio_risk_krw='10000',
    )

    assert [row['target_quantity'] for row in result] == [10, 89]
    assert result[1]['audit']['redistributed_additional_quantity'] == 40
    assert sum(Decimal(row['audit']['additional_cash_committed_krw']) for row in result) == Decimal('9949.5')


def test_portfolio_mode_keeps_fee_inclusive_plan_risk_below_existing_ceiling():
    result = calculate_core_quantity_targets(
        [candidate(1, '005930')], account_equity_krw='100000', available_cash_krw='100000',
        available_portfolio_risk_krw='10000',
    )[0]

    assert result['target_quantity'] == 272
    assert Decimal(result['audit']['additional_portfolio_risk_krw']) == Decimal('1496')


@pytest.mark.parametrize('changes', [
    {'stop_loss_price': None}, {'pending_buy_quantity': 'unknown'},
    {'symbol': '005930 '}, {'symbol': ['005930']}, {'core_plan_item_id': 2},
])
def test_unproven_pending_commitment_blocks_new_buys_for_the_whole_cohort(changes):
    source = candidate(1, '005930', filled_quantity=10, pending_buy_quantity=2)
    source.update(changes)
    result = calculate_core_quantity_targets(
        [source, candidate(2, '000660')], account_equity_krw='100000', available_cash_krw='10000',
        available_portfolio_risk_krw='1000',
    )

    assert [row['target_quantity'] for row in result] == [10, 0]
    assert all('portfolio_risk_commitments_unproven' in row['audit']['reasons'] for row in result)


@pytest.mark.parametrize('headroom,target,reduction', [('0', 10, 40), ('55', 20, 30)])
def test_pending_overage_reduces_targets_without_spending_projected_cancellation_refunds(headroom, target, reduction):
    result = calculate_core_quantity_targets(
        [candidate(1, '005930', filled_quantity=10, pending_buy_quantity=40), candidate(2, '000660')],
        account_equity_krw='100000', available_cash_krw='100000',
        symbol_exposure_krw={'005930': '1000'},
        reserved_buy_notional_by_symbol={'005930': '4000'},
        available_portfolio_risk_krw=headroom,
    )

    assert [row['target_quantity'] for row in result] == [target, 0]
    assert result[0]['pending_buy_quantity_to_reduce'] == reduction
    assert sum(row['additional_buy_quantity'] for row in result) == 0
    assert Decimal(result[0]['audit']['pending_risk_over_budget_krw']) == Decimal('220') - Decimal(headroom)
    assert Decimal(result[0]['audit']['portfolio_target_risk_committed_krw']) == Decimal(headroom)


@pytest.mark.parametrize('changes', [
    {'confidence_score_10': '5.9'}, {'entry_closed': True}, {'target_price': None},
])
def test_observation_only_pending_risk_is_reserved_before_other_candidates_are_sized(changes):
    result = calculate_core_quantity_targets(
        [candidate(1, '005930', filled_quantity=10, pending_buy_quantity=20, **changes), candidate(2, '000660')],
        account_equity_krw='100000', available_cash_krw='10000',
        available_portfolio_risk_krw='132',
    )

    assert [row['target_quantity'] for row in result] == [10, 4]
    assert result[0]['pending_buy_quantity_to_reduce'] == 20
    assert Decimal(result[1]['audit']['pending_portfolio_risk_krw']) == Decimal('110')
    assert Decimal(result[1]['audit']['additional_portfolio_risk_krw']) == Decimal('22')


def test_residuals_share_symbol_headroom_between_independent_roles_without_pending_refunds():
    result = calculate_core_quantity_targets(
        [candidate(1, '005930', stop_loss_price='98', pending_buy_quantity=250),
         candidate(2, '005930', stop_loss_price='98', decision_agent_name='short-term-decider')],
        account_equity_krw='100000', available_cash_krw='100000',
        reserved_buy_notional_by_symbol={'005930': '25000'},
        available_portfolio_risk_krw='1500',
    )

    assert [row['target_quantity'] for row in result] == [275, 25]
    assert [row['additional_buy_quantity'] for row in result] == [25, 25]
    assert [row['decision_agent_name'] for row in result] == ['signal-decider', 'short-term-decider']
    assert sum(row['target_quantity'] * 100 for row in result) == 30000
    assert Decimal(result[0]['audit']['portfolio_target_risk_committed_krw']) == Decimal('750')


def test_portfolio_residuals_preserve_lifetime_fills_and_one_shared_total_budget():
    result = calculate_core_quantity_targets(
        [candidate(1, '005930', filled_quantity=10, pending_buy_quantity=5),
         candidate(2, '000660', filled_quantity=5)],
        account_equity_krw='100000', available_cash_krw='100000',
        max_total_buy_notional_krw='4500', available_portfolio_risk_krw='1500',
    )

    assert sum(row['target_quantity'] * 100 for row in result) == 4500
    assert sum(row['additional_buy_quantity'] for row in result) == 25
    assert Decimal(result[0]['audit']['portfolio_additional_cash_committed_krw']) == Decimal('2512.5')
    assert result[0]['target_quantity'] >= 10
    assert result[1]['target_quantity'] >= 5


def test_portfolio_liquidity_limit_counts_both_roles_fills_and_pending_orders():
    result = calculate_core_quantity_targets(
        [candidate(1, '005930', filled_quantity=4, pending_buy_quantity=2, max_safe_notional_krw='1000'),
         candidate(2, '005930', filled_quantity=1, max_safe_notional_krw='2000',
                   decision_agent_name='short-term-decider')],
        account_equity_krw='100000', available_cash_krw='100000',
        reserved_buy_notional_by_symbol={'005930': '200'},
        available_portfolio_risk_krw='1500',
    )

    assert [row['target_quantity'] for row in result] == [8, 2]
    assert sum(row['additional_buy_quantity'] for row in result) == 3


def test_whole_share_residuals_are_independent_of_input_order_and_preserve_sources():
    source = [candidate(1, '005930'), candidate(2, '000660')]
    before = [dict(row) for row in source]
    kwargs = dict(account_equity_krw='100000', available_cash_krw='350', available_portfolio_risk_krw='1500')
    forward = calculate_core_quantity_targets(source, **kwargs)
    reverse = calculate_core_quantity_targets(list(reversed(source)), **kwargs)

    assert {row['core_plan_item_id']: row['target_quantity'] for row in forward} == {1: 2, 2: 1}
    assert {row['core_plan_item_id']: row['target_quantity'] for row in reverse} == {1: 2, 2: 1}
    assert source == before


def test_large_cash_amount_is_floored_with_decimal_cost_without_a_per_share_loop():
    result = calculate_core_quantity_targets(
        [candidate(1, '005930')], account_equity_krw='1000000000000000',
        available_cash_krw='1000000000000', available_portfolio_risk_krw='1000000000000',
    )[0]

    assert result['target_quantity'] == 9950248756
    assert Decimal(result['audit']['additional_cash_committed_krw']) == Decimal('999999999978')
    assert result['audit']['redistribution_method'] == 'one_pass_weight_then_plan_item_id'


@pytest.mark.parametrize('headroom', [-1, 'NaN', True, 'bad', 'Infinity'])
def test_portfolio_headroom_must_be_a_known_nonnegative_money_amount(headroom):
    with pytest.raises(ValueError, match='Invalid Core quantity sizing limits'):
        calculate_core_quantity_targets(
            [candidate(1, '005930')], account_equity_krw='100000', available_cash_krw='10000',
            available_portfolio_risk_krw=headroom,
        )


def test_pending_cost_reserve_cannot_be_regranted_as_additional_cash():
    result = calculate_core_quantity_targets(
        [candidate(1, '005930', pending_buy_quantity=995)],
        account_equity_krw='10000000', available_cash_krw='500',
        available_portfolio_risk_krw='10000',
    )[0]

    assert result['target_quantity'] == 995
    assert result['additional_buy_quantity'] == 0
    assert Decimal(result['audit']['available_cash_before_pending_cost_reserve_krw']) == Decimal('500')
    assert Decimal(result['audit']['pending_buy_cost_reserve_krw']) == Decimal('497.5')
    assert Decimal(result['audit']['allocation_cash_krw']) == Decimal('2.5')


def test_partial_pending_cost_reserve_leaves_only_fee_inclusive_cash_for_new_shares():
    result = calculate_core_quantity_targets(
        [candidate(1, '005930', pending_buy_quantity=990)],
        account_equity_krw='10000000', available_cash_krw='1000',
        available_portfolio_risk_krw='10000',
    )[0]

    assert result['target_quantity'] == 995
    assert result['additional_buy_quantity'] == 5
    assert Decimal(result['audit']['pending_buy_cost_reserve_krw']) == Decimal('495')
    assert Decimal(result['audit']['allocation_cash_krw']) == Decimal('505')
    assert Decimal(result['audit']['additional_cash_committed_krw']) == Decimal('502.5')


@pytest.mark.parametrize('changes', [
    {'confidence_score_10': '5.9'}, {'entry_closed': True}, {'target_price': None},
])
def test_observation_only_pending_orders_keep_their_cost_reserve(changes):
    result = calculate_core_quantity_targets(
        [candidate(1, '005930', pending_buy_quantity=990, **changes), candidate(2, '000660')],
        account_equity_krw='10000000', available_cash_krw='1000',
        available_portfolio_risk_krw='10000',
    )

    assert [row['target_quantity'] for row in result] == [0, 5]
    assert result[0]['pending_buy_quantity_to_reduce'] == 990
    assert Decimal(result[1]['audit']['pending_buy_cost_reserve_krw']) == Decimal('495')


def test_projected_pending_cancellation_does_not_release_its_cost_reserve():
    result = calculate_core_quantity_targets(
        [candidate(1, '005930', pending_buy_quantity=995, max_safe_notional_krw='0'),
         candidate(2, '000660')],
        account_equity_krw='10000000', available_cash_krw='500',
        available_portfolio_risk_krw='10000',
    )

    assert [row['target_quantity'] for row in result] == [0, 0]
    assert result[0]['pending_buy_quantity_to_reduce'] == 995
    assert Decimal(result[1]['audit']['allocation_cash_krw']) == Decimal('2.5')


def test_legacy_mode_does_not_add_pending_cost_reservations():
    result = calculate_core_quantity_targets(
        [candidate(1, '005930', pending_buy_quantity=995)],
        account_equity_krw='10000000', available_cash_krw='500',
    )[0]

    assert result['target_quantity'] == 1000
    assert result['additional_buy_quantity'] == 5
    assert result['audit']['schema_version'] == 'core_quantity_sizing_v1'


@pytest.mark.parametrize('role', ['short-term-decider', 'signal-decider'])
@pytest.mark.parametrize('stop,maximum', [('99', 300), ('80', 75)])
def test_maximum_score_and_upside_cannot_relax_exposure_or_risk(role, stop, maximum):
    row, = calculate_core_quantity_targets(
        [candidate(1, '005930', decision_agent_name=role, entry_score_10=10,
                   stop_loss_price=stop, target_price='10000')],
        account_equity_krw='100000', available_cash_krw='100000',
    )
    assert row['target_quantity'] == maximum
    assert row['target_quantity'] * 100 <= 30_000
    assert row['target_quantity'] * (100 - int(stop)) <= 1_500


def signal_candidate():
    return candidate(
        1, '005930', decision_snapshot_id=42, entry_score_10=4.5,
        entry_expectancy_eligible=True, holding_horizon_sessions=5,
        signal_rebound={
            'model': 'signal_rebound_v1', 'atr': '8', 'reason': 'positive_net',
            'edge': {
                'score': 4.5, 'symbol': '005930', 'snapshot_id': 42,
                'trigger': 100, 'chase_limit': 100, 'target': 130, 'stop': 95,
                'net_pct': 0.2, 'cost_bps': 51, 'source_dates': 3, 'holding_sessions': 5,
            },
        },
    )


def test_positive_net_signal_keeps_real_weight_and_all_risk_limits():
    row = signal_candidate()
    result, = calculate_core_quantity_targets(
        [row], account_equity_krw='100000', available_cash_krw='10000',
        available_portfolio_risk_krw=55, min_entry_score_10=6,
    )
    assert result['target_quantity'] == 10  # 55 KRW / (5 KRW stop + 0.5 KRW costs)
    assert Decimal(result['audit']['allocation_weight']) == Decimal('0.45') * Decimal('29.5') / 5
    assert result['audit']['signal_rebound'] == row['signal_rebound']


@pytest.mark.parametrize('changes', [
    {'decision_agent_name': 'short-term-decider'}, {'entry_expectancy_eligible': False},
    {'holding_horizon_sessions': 3}, {'decision_snapshot_id': 99}, {'symbol': '000660'},
    {'entry_score_10': 4.6}, {'entry_score_10': 0}, {'trigger_price': 99}, {'chase_limit_price': 101},
    {'stop_loss_price': 96}, {'target_price': 131}, {'signal_rebound': None},
])
def test_positive_net_signal_cannot_transfer_to_a_different_source_or_contract(changes):
    row = signal_candidate() | changes
    result, = calculate_core_quantity_targets(
        [row], account_equity_krw='100000', available_cash_krw='10000',
    )
    assert result['target_quantity'] == 0
    assert 'observation_only_confidence' in result['audit']['reasons']


@pytest.mark.parametrize('changes', [
    {'net_pct': -0.01}, {'net_pct': 0}, {'net_pct': 'NaN'}, {'net_pct': True},
    {'source_dates': 2}, {'cost_bps': 49}, {'cost_bps': None},
])
def test_positive_net_signal_rejects_inadequate_evidence(changes):
    row = signal_candidate()
    row['signal_rebound']['edge'].update(changes)
    result, = calculate_core_quantity_targets(
        [row], account_equity_krw='100000', available_cash_krw='10000',
    )
    assert result['target_quantity'] == 0
    assert 'observation_only_confidence' in result['audit']['reasons']


@pytest.mark.parametrize('limits', [
    {'min_entry_score_10': 7}, {'round_trip_cost_bps': 52}, {'available_portfolio_risk_krw': 0},
])
def test_positive_net_signal_cannot_override_tighter_limits_or_reduce_existing_fills(limits):
    row = signal_candidate() | {'filled_quantity': 3}
    result, = calculate_core_quantity_targets(
        [row], account_equity_krw='100000', available_cash_krw='10000', **limits,
    )
    assert result['target_quantity'] == 3
    assert result['additional_buy_quantity'] == 0
