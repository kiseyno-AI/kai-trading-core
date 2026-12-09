from datetime import datetime, timedelta, timezone

import pytest

from app.orders.entry_expectancy import estimate_entry_expectancy


AS_OF = datetime(2026, 12, 9, 12, tzinfo=timezone.utc)


def candidate(**changes):
    return {
        'decision_agent_name': 'short-term-decider', 'holding_horizon_sessions': 3,
        'trigger_price': '100', 'chase_limit_price': '100',
        'target_price': '110', 'stop_loss_price': '95', **changes,
    }


def observations(outcomes, **changes):
    day = datetime(2026, 8, 3, 3, tzinfo=timezone.utc)
    rows = []
    for index, outcome in enumerate(outcomes):
        while day.weekday() >= 5:
            day += timedelta(days=1)
        horizon_end = day + timedelta(days=7)
        rows.append({
            **candidate(), 'symbol': '005930',
            'source_snapshot_id': f'{changes.get("symbol", "005930")}-{index}',
            'source_day': day.date().isoformat(), 'source_created_at': day,
            'horizon_end_at': horizon_end, 'outcome_known_at': horizon_end,
            'outcome': outcome, **changes,
        })
        day += timedelta(days=1)
    return rows


def test_missing_population_does_not_invent_probabilities_or_change_allocation():
    result = estimate_entry_expectancy(candidate(), [], as_of=AS_OF)

    assert result['status'] == 'unavailable'
    assert result['allocation_multiplier'] == 1
    assert result['p_target_first'] is None
    assert result['expected_net_return_pct'] is None
    assert 'source_population_incomplete' in result['reasons']


def test_complete_role_horizon_evidence_produces_costed_probabilities_and_bounded_weight():
    result = estimate_entry_expectancy(
        candidate(), observations(['target_first'] * 60),
        as_of=AS_OF, population_complete=True, round_trip_cost_bps=50,
    )

    assert result['status'] == 'available'
    assert result['p_target_first'] == pytest.approx(0.7222222222)
    assert result['p_stop_first'] == pytest.approx(0.1111111111)
    assert result['p_timeout'] == pytest.approx(0.1666666667)
    assert result['p_target_first'] + result['p_stop_first'] + result['p_timeout'] == pytest.approx(1)
    # 72.222% * 10% - 11.111% * 5% + 16.667% * 0% - 0.5%.
    assert result['expected_net_return_pct'] == pytest.approx(6.1666666667)
    assert result['allocation_multiplier'] == 1.5
    assert result['evidence']['entered_observations'] == 60
    assert result['evidence']['effective_dates'] == 20


def test_a_censored_mature_source_prevents_resolved_only_selection():
    rows = observations(['target_first'] * 60)
    rows[0]['outcome'] = 'censored'
    result = estimate_entry_expectancy(candidate(), rows, as_of=AS_OF, population_complete=True)

    assert result['status'] == 'unavailable'
    assert result['allocation_multiplier'] == 1
    assert result['p_target_first'] is None
    assert result['evidence']['censored_observations'] == 1
    assert result['evidence']['mature_observations'] == 60
    assert 'mature_cohort_censored' in result['reasons']


@pytest.mark.parametrize('changes,reason', [
    ({'decision_agent_name': 'signal-decider'}, 'role_mismatch'),
    ({'holding_horizon_sessions': 2}, 'horizon_mismatch'),
    ({'target_price': '190'}, 'economic_geometry_mismatch'),
    ({'stop_loss_price': '98'}, 'geometry_cell_mismatch'),
    ({'source_day': '2020-01-01'}, 'stale_source'),
    ({'source_created_at': AS_OF + timedelta(hours=1)}, 'source_after_cutoff'),
    ({'horizon_end_at': AS_OF + timedelta(hours=1)}, 'immature_horizon'),
])
def test_only_as_of_matching_role_horizon_and_geometry_can_influence_estimate(changes, reason):
    rows = observations(['target_first'] * 60)
    foreign = observations(['stop_first'] * 20, symbol='000660', **changes)
    baseline = estimate_entry_expectancy(candidate(), rows, as_of=AS_OF, population_complete=True)
    result = estimate_entry_expectancy(candidate(), rows + foreign, as_of=AS_OF, population_complete=True)

    assert result['status'] == 'available'
    assert result['p_target_first'] == pytest.approx(baseline['p_target_first'])
    assert result['evidence']['excluded'][reason] == 20


def test_a_mature_label_published_after_cutoff_is_censored_instead_of_backdated():
    rows = observations(['target_first'] * 60)
    rows[0]['outcome_known_at'] = AS_OF + timedelta(seconds=1)
    result = estimate_entry_expectancy(candidate(), rows, as_of=AS_OF, population_complete=True)

    assert result['status'] == 'unavailable'
    assert result['evidence']['censored_observations'] == 1
    assert result['evidence']['excluded']['outcome_after_cutoff'] == 1
    assert result['evidence']['outcome_counts']['target_first'] == 59
    assert result['evidence']['outcome_counts']['censored'] == 1


def test_repeated_role_symbol_day_snapshots_do_not_create_independent_evidence():
    rows = observations(['target_first'] * 60)
    repeated = [{
        **row, 'source_snapshot_id': f'later-{row["source_snapshot_id"]}',
        'source_created_at': row['source_created_at'] + timedelta(hours=1),
        'outcome': 'stop_first',
    } for row in rows]
    result = estimate_entry_expectancy(
        candidate(), list(reversed(repeated + rows)), as_of=AS_OF, population_complete=True,
    )

    assert result['p_target_first'] == pytest.approx(0.7222222222)
    assert result['evidence']['entered_observations'] == 60
    assert result['evidence']['excluded']['duplicate_source_day'] == 60


def test_earliest_source_is_selected_before_matching_economic_geometry():
    rows = observations(['target_first'] * 60)
    later_matching = {**rows[0], 'source_snapshot_id': 'later',
                      'source_created_at': rows[0]['source_created_at'] + timedelta(hours=1)}
    rows[0]['target_price'] = '190'
    result = estimate_entry_expectancy(
        candidate(), rows + [later_matching], as_of=AS_OF, population_complete=True,
    )

    assert result['evidence']['entered_observations'] == 59
    assert result['evidence']['excluded']['economic_geometry_mismatch'] == 1
    assert result['evidence']['excluded']['duplicate_source_day'] == 1


def test_complete_non_entries_stay_in_coverage_but_not_conditional_outcome_probabilities():
    rows = observations(['target_first'] * 60)
    non_entries = observations(['not_entered'] * 60, symbol='000660', entry_price=None)
    result = estimate_entry_expectancy(
        candidate(), rows + non_entries, as_of=AS_OF, population_complete=True,
    )

    assert result['status'] == 'available'
    assert result['p_target_first'] == pytest.approx(0.7222222222)
    assert result['evidence']['mature_observations'] == 120
    assert result['evidence']['not_entered_observations'] == 60
    assert result['evidence']['entered_observations'] == 60
    assert result['p_entry'] is None


@pytest.mark.parametrize('role,horizon,count,reason', [
    ('short-term-decider', 3, 9, 'insufficient_source_dates'),
    ('signal-decider', 5, 10, 'insufficient_effective_dates'),
])
def test_finite_sample_gates_require_source_dates_and_overlap_discounted_strength(role, horizon, count, reason):
    row_changes = {'decision_agent_name': role, 'holding_horizon_sessions': horizon}
    result = estimate_entry_expectancy(
        candidate(**row_changes), observations(['target_first'] * count, **row_changes),
        as_of=AS_OF, population_complete=True,
    )

    assert result['status'] == 'unavailable'
    assert result['allocation_multiplier'] == 1
    assert result['p_target_first'] is None
    assert reason in result['reasons']
    assert result['evidence']['source_dates'] == count
    assert result['evidence']['effective_dates'] == pytest.approx(count / horizon)


def test_early_exit_label_is_eligible_only_after_its_entire_holding_window_matures():
    rows = observations(['target_first'] * 60)
    for row in rows:
        row['outcome_known_at'] = row['source_created_at'] + timedelta(days=1)
    result = estimate_entry_expectancy(candidate(), rows, as_of=AS_OF, population_complete=True)

    assert result['status'] == 'available'
    assert result['evidence']['entered_observations'] == 60


@pytest.mark.parametrize('return_fields', [
    {'timeout_return_pct': 3, 'return_basis': 'gross'},
    {'timeout_return_pct': 2.3, 'return_basis': 'net', 'realized_cost_bps': 70},
    {'timeout_gross_return_pct': 3},
])
def test_observed_timeout_payoff_and_its_prior_enter_ev_without_double_charging_costs(return_fields):
    result = estimate_entry_expectancy(
        candidate(), observations(['timeout'] * 60, **return_fields),
        as_of=AS_OF, population_complete=True, round_trip_cost_bps=50,
    )

    assert result['status'] == 'available'
    assert result['p_timeout'] == pytest.approx(0.8333333333)
    assert result['timeout_gross_return_pct'] == pytest.approx(2.4)
    assert result['expected_net_return_pct'] == pytest.approx(1.5)
    assert 1 < result['allocation_multiplier'] <= 1.5


def test_negative_net_expectancy_reduces_weight_only_after_uncertainty_is_accounted_for():
    result = estimate_entry_expectancy(
        candidate(), observations(['stop_first'] * 60), as_of=AS_OF, population_complete=True,
    )

    assert result['status'] == 'available'
    assert result['expected_net_return_pct'] == pytest.approx(-3.8333333333)
    assert result['net_return_upper_pct'] < 0
    assert 0.5 <= result['allocation_multiplier'] < 1


@pytest.mark.parametrize('return_fields', [
    {}, {'timeout_return_pct': 3},
    {'timeout_return_pct': 'NaN', 'return_basis': 'gross'},
    {'timeout_return_pct': 3, 'return_basis': 'net'},
    {'timeout_return_pct': 3, 'return_basis': 'net', 'realized_cost_bps': -1},
    {'timeout_return_pct': 20, 'return_basis': 'gross'},
])
def test_missing_timeout_payoff_or_cost_basis_is_censored_instead_of_assumed_zero(return_fields):
    result = estimate_entry_expectancy(
        candidate(), observations(['timeout'] * 60, **return_fields),
        as_of=AS_OF, population_complete=True,
    )

    assert result['status'] == 'unavailable'
    assert result['allocation_multiplier'] == 1
    assert result['evidence']['censored_observations'] == 60
    assert result['evidence']['excluded']['invalid_timeout_payoff'] == 60


def test_many_same_day_symbols_cannot_turn_one_source_date_into_many_independent_trials():
    rows = observations(['target_first'] * 30 + ['stop_first'] * 30)
    repeated_symbols = [{
        **row, 'source_snapshot_id': f'other-{row["source_snapshot_id"]}', 'symbol': '000660',
        'source_day': row['source_created_at'].date(),
    } for row in rows[:30]]
    baseline = estimate_entry_expectancy(candidate(), rows, as_of=AS_OF, population_complete=True)
    result = estimate_entry_expectancy(
        candidate(), rows + repeated_symbols, as_of=AS_OF, population_complete=True,
    )

    assert result['p_target_first'] == pytest.approx(baseline['p_target_first'])
    assert result['posterior_standard_error_pct'] == pytest.approx(baseline['posterior_standard_error_pct'])
    assert result['evidence']['source_dates'] == 60


def test_a_source_snapshot_relabelled_as_another_source_day_is_not_another_trial():
    rows = observations(['target_first'] * 60)
    repeated = {**rows[0], 'source_day': '2026-08-01'}
    result = estimate_entry_expectancy(
        candidate(), rows + [repeated], as_of=AS_OF, population_complete=True,
    )

    assert result['evidence']['entered_observations'] == 60
    assert result['evidence']['excluded']['duplicate_source_snapshot'] == 1


def test_uncertain_positive_edge_has_neutral_allocation_and_scores_do_not_supply_probability():
    rows = observations(['target_first'] * 10)
    result = estimate_entry_expectancy(
        candidate(confidence_score_10=10, entry_score_10=9.99), rows,
        as_of=AS_OF, population_complete=True,
    )
    changed_score = estimate_entry_expectancy(
        candidate(confidence_score_10=0, entry_score_10=0), rows,
        as_of=AS_OF, population_complete=True,
    )

    assert result['status'] == 'available'
    assert result['expected_net_return_pct'] > 0
    assert result['net_return_lower_pct'] < 0 < result['net_return_upper_pct']
    assert result['allocation_multiplier'] == 1
    assert result['p_target_first'] == changed_score['p_target_first']


@pytest.mark.parametrize('changes,kwargs', [
    ({'holding_horizon_sessions': 5}, {}),
    ({'holding_horizon_sessions': None}, {}),
    ({'decision_agent_name': 'other'}, {}),
    ({'stop_loss_price': 'NaN'}, {}),
    ({'target_price': '1e200'}, {}),
    ({}, {'as_of': datetime(2026, 12, 9)}),
    ({}, {'round_trip_cost_bps': 'NaN'}),
    ({}, {'min_effective_dates': 0}),
    ({}, {'min_source_dates': True}),
])
def test_invalid_candidates_or_policy_are_unavailable_without_throwing(changes, kwargs):
    result = estimate_entry_expectancy(
        candidate(**changes), observations(['target_first'] * 60, **changes),
        **{'as_of': AS_OF, 'population_complete': True, **kwargs},
    )

    assert result['status'] == 'unavailable'
    assert result['allocation_multiplier'] == 1
    assert result['expected_net_return_pct'] is None
