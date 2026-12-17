"""Economic selection, frozen paper evidence and cost timing for version 2."""

import json

import numpy as np
import pytest

from app.analytics.weekly_numeric import build_numeric_review_v2
from tests.test_weekly_numeric import WEEK, panel


def test_fee_scenario_is_separate_from_prediction_floor_and_advisory_only():
    report = build_numeric_review_v2(panel(), week_start=WEEK)
    assert report['schema_version'] == 'krx_numeric_review_v2'
    assert report['advisory_only'] and not report['protocol']['live_promotion']
    assert report['protocol']['min_predicted_gross_pct'] == 0.51
    costs = report['protocol']['reference_costs']
    assert costs['buy_commission_pct'] == 0.003505814
    assert costs['sell_commission_pct'] == 0.003562170
    assert costs['sell_tax_pct'] == 0.199783802
    assert costs['buy_slippage_bps'] == costs['sell_slippage_bps'] == 15
    assert costs['buy_source'] == costs['sell_source'] == 'assumed_stress'
    multiplier = 0.9985 * (1 - 0.00203345972) / (1.0015 * 1.00003505814)
    first = report['groups'][0]
    assert first['leader']['net_pct'] == pytest.approx(103 * multiplier - 100)
    assert first['leader']['excess_pp'] == pytest.approx(6 * multiplier)
    assert first['shadow']['gross_to_net_multiplier'] == pytest.approx(multiplier)
    assert '000030' not in json.dumps(report['summary'], allow_nan=False)
    json.dumps(report, allow_nan=False)


def test_partial_exposure_cannot_outperform_just_by_sitting_in_cash():
    from app.analytics.numeric_costs import REFERENCE
    from app.analytics.numeric_regression import performance

    equal = performance(np.array([-2.0]), np.array([-2.0] * 4), costs=REFERENCE)
    assert equal['excess_pp'] == pytest.approx(0)
    assert equal['net_pct'] == pytest.approx(equal['benchmark_pct'])
    cash = performance(np.array([]), np.array([-2.0] * 4), costs=REFERENCE)
    assert cash['net_pct'] == cash['excess_pp'] == cash['stress_pct'] == 0


def test_economic_leader_must_survive_removing_one_symbol_and_one_week():
    from app.analytics.numeric_regression import diagnostics, economic_rank

    good = {
        'excess_pp': 1.0,
        'net_pct': 1.8,
        'benchmark_pct': 0.8,
        'rank_ic': 0.4,
        'stress_pct': 0.8,
        'positions': 3,
        'error': 1.0,
        'null_error': 2.0,
        'raw_mse': 1.0,
        'contributions': {'A': 0.4, 'B': 0.3, 'C': 0.3},
    }
    row = diagnostics(('r5',), [good] * 16, 16)
    assert row['status'] == 'candidate'
    assert row['mean_ex_best_symbol_pp'] == pytest.approx(0.6)
    assert row['largest_gain_share_pct'] == pytest.approx(40)
    weak = diagnostics(('value',), [{**good, 'error': 0.1, 'contributions': {'A': 1.0}}] * 16, 16)
    assert weak['oos_r2'] > row['oos_r2']
    assert weak['status'] == 'hold'
    accurate = dict(row, oos_r2=0.99, net_lower_bound_pct=0.1, excess_lower_bound_pp=0.1)
    assert economic_rank(row) > economic_rank(accurate) > economic_rank(weak)
    shock = dict(good, net_pct=50.0, excess_pp=49.2, contributions={'X': 49.2})
    unstable = diagnostics(('r20',), [good] * 15 + [shock], 16)
    assert unstable['net_lower_bound_pct'] < 0
    assert unstable['status'] == 'hold'


def test_predictions_on_hold_disclose_uncertainty_ranking_and_reasons():
    report = build_numeric_review_v2(panel(), week_start=WEEK)
    group = report['groups'][0]
    assert group['status'] == 'hold'
    assert group['leader']['features'] == ['r5']
    assert group['leader']['uncertainty_pct'] == pytest.approx(0, abs=1e-8)
    evidence = group['evidence']['000030']
    assert evidence['as_of'] == '2026-12-11'
    assert evidence['status'] == 'hold' and evidence['reasons']
    assert evidence['market_rank_pct'] == 100
    assert evidence['predicted_gross_pct'] == pytest.approx(3.625)
    assert evidence['predicted_net_pct'] < evidence['predicted_gross_pct']
    assert evidence['uncertainty_pct'] == group['leader']['uncertainty_pct']
    assert 'buy' not in evidence


def test_daily_refresh_uses_frozen_fit_and_prior_session_ranks_only():
    from datetime import timedelta

    from app.analytics.numeric_outcomes import numeric_outcomes
    from app.analytics.weekly_numeric import refresh_paper_group

    prices = panel()
    group = build_numeric_review_v2(prices, week_start=WEEK)['groups'][2]
    first = WEEK + timedelta(weeks=1)
    prices.loc[prices.day == first, 'r5'] *= -1
    rows = numeric_outcomes(prices, through=first)
    rows = rows[rows.day == first]
    daily = refresh_paper_group(group, rows)
    assert daily['shadow']['coefficients'] == group['shadow']['coefficients']
    assert daily['shadow']['entry_day'] == '2026-12-15'
    assert daily['shadow']['exit_day'] == '2026-12-21'
    assert daily['evidence']['000001']['as_of'] == '2026-12-14'
    assert daily['evidence']['000001']['market_rank_pct'] == 100
    assert group['shadow']['entry_day'] == '2026-12-14'
    assert group['evidence']['000030']['market_rank_pct'] == 100
    for bad in (rows.iloc[:5], rows.assign(market='KOSDAQ'), rows.assign(day=WEEK)):
        with pytest.raises(ValueError):
            refresh_paper_group(group, bad)


def _signed(body):
    from hashlib import sha256

    encoded = json.dumps(body, ensure_ascii=False, sort_keys=True, separators=(',', ':'), allow_nan=False)
    return {
        **body,
        'integrity': {
            'algorithm': 'sha256',
            'canonicalization': 'json-sort-keys-compact-utf8-v1',
            'payload_sha256': sha256(encoded.encode()).hexdigest(),
        },
    }


def _measurements():
    return {
        'schema_version': 'weekly-slippage-v1',
        'week_start': '2026-12-07',
        'window_start': '2026-09-21',
        'through': '2026-12-11',
        'advisory_only': True,
        'coverage': {'orders': 160, 'filled': 140, 'matched': 120},
        'estimates': [
            {
                'side': side,
                'order_type': kind,
                'session': 'regular',
                'orders': 40,
                'filled': 35,
                'matched': 30,
                'days': 10,
                'usable': True,
                'adverse_mid_bps': 20,
                'upper_mid_bps': 25 if kind == 'market' else 22,
            }
            for side in ('buy', 'sell')
            for kind in ('limit', 'market')
        ],
    }


def test_exec_slippage_can_only_increase_prospective_costs_and_is_locked_on_replay():
    from datetime import timedelta

    prices = panel()
    plain = build_numeric_review_v2(prices, week_start=WEEK)
    observations = _measurements()
    observations['estimates'][2].update(usable=False, days=9)
    observed = build_numeric_review_v2(prices, week_start=WEEK, slippage=_signed(observations))
    costs = observed['protocol']['forward_costs']
    assert costs['buy_slippage_bps'] == 25 and costs['buy_source'] == 'regular_upper_stress'
    assert costs['sell_slippage_bps'] == 25 and costs['sell_source'] == 'regular_upper_stress'
    assert plain['summary'] == observed['summary']
    assert plain['groups'][0]['trials'] == observed['groups'][0]['trials']
    plain_future = build_numeric_review_v2(prices, week_start=WEEK + timedelta(weeks=1), previous_review=plain)
    observed_future = build_numeric_review_v2(prices, week_start=WEEK + timedelta(weeks=1), previous_review=observed)
    assert observed_future['summary']['forward'][0]['net_pct'] < plain_future['summary']['forward'][0]['net_pct']


def test_wrong_week_broken_digest_and_false_exec_support_cannot_change_costs():
    from app.analytics.numeric_costs import forecast_costs

    valid = _measurements()
    forged = _signed(valid)
    forged['through'] = '2026-12-18'
    duplicated = _measurements()
    duplicated['estimates'][0] = duplicated['estimates'][1]
    for bad in (forged, _signed(dict(valid, through='2026-12-18')), _signed(duplicated)):
        with pytest.raises(ValueError):
            forecast_costs(WEEK, bad)
    for invalid in ({'matched': True}, {'days': 2}, {'upper_mid_bps': 800}, {'filled': 40}):
        bad = _measurements()
        bad['estimates'][0].update(invalid)
        with pytest.raises(ValueError):
            forecast_costs(WEEK, _signed(bad))


def test_true_signal_stays_paper_only_and_holdout_cannot_change_the_chosen_model():
    prices = panel(weeks=23)
    report = build_numeric_review_v2(prices, week_start=WEEK)
    group = report['groups'][0]
    assert group['status'] == 'review'
    assert group['evidence']['000030']['status'] == 'paper_candidate'
    assert group['evidence']['000001']['status'] == 'hold'
    prices.loc[prices.day == WEEK, 'close'] = 200 - prices.loc[prices.day == WEEK, 'close']
    changed = build_numeric_review_v2(prices, week_start=WEEK)['groups'][0]
    assert changed['trials'] == group['trials']
    assert changed['leader']['features'] == group['leader']['features']
    assert changed['status'] == 'hold'


def test_empty_forward_basket_distinguishes_cash_from_completed_trades():
    from datetime import timedelta

    prices = panel()
    report = build_numeric_review_v2(prices, week_start=WEEK)
    report['groups'][0]['shadow']['buy'] = []
    future = build_numeric_review_v2(prices, week_start=WEEK + timedelta(weeks=1), previous_review=report)
    cash = future['summary']['forward'][0]
    assert cash['positions'] == 0 and cash['net_pct'] == 0
