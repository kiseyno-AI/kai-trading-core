"""End-to-end numerical screening on stored prices only."""

import itertools
import json
from datetime import date, timedelta

import numpy as np
import pandas as pd
import pytest

from app.analytics.weekly_forward_trial import session_dates
from app.analytics.weekly_numeric import build_numeric_review

WEEK = date(2026, 12, 7)


def panel(weeks=9, market='KOSPI'):
    rng = np.random.default_rng(739)
    days = [day for i in range(weeks, -2, -1) for day in session_dates(WEEK - timedelta(weeks=i))]
    rows = []
    for day, known in itertools.pairwise(days):
        for i in range(30):
            fields = rng.uniform(0.05, 0.95, 8)
            rows.append(
                {
                    'day': day,
                    'bar_known_open': known,
                    'symbol': f'{i + 1:06d}',
                    'market': market,
                    'open': 100,
                    'high': 110,
                    'low': 90,
                    'close': 100 + (i - 14.5) / 4,
                    'volume': 100,
                    'turnover': 10000,
                    'available': True,
                    'r5': i / 2,
                    'r20': fields[0],
                    'volume_ratio': fields[1],
                    'atr_pct': fields[2],
                    'momentum': fields[3],
                    'value': fields[4],
                    'advanced_value': fields[5],
                    'low_risk': fields[6],
                    'low_beta': fields[7],
                    'composite': 1 - i / 30,
                }
            )
    return pd.DataFrame(rows)


def test_numeric_search_covers_all_subsets_and_does_not_use_agent_data():
    frame = panel()
    report = build_numeric_review(frame, week_start=WEEK)
    assert report['advisory_only'] is True
    assert report['summary']['status'] == 'hold'
    assert report['summary']['tested'] == 129 * 3
    assert report['summary']['reviewable'] == 0
    first = report['groups'][0]
    assert (first['market'], first['horizon']) == ('KOSPI', 1)
    assert len(first['trials']) == 129
    assert first['leader']['features'] == ['r5']
    assert first['leader']['oos_r2'] == pytest.approx(1)
    assert first['leader']['rank_ic'] == pytest.approx(1)
    assert first['leader']['adjusted_p'] > 0.05
    plan = first['shadow']
    assert plan['entry_day'] == plan['exit_day'] == '2026-12-14'
    assert plan['buy'] == ['000030', '000029', '000028', '000027', '000026', '000025']
    assert plan['coefficients']['r5'] > 0
    assert plan['sell_at'] == 'scheduled_close'
    assert '000030' not in json.dumps(report['summary'], allow_nan=False)
    json.dumps(report, allow_nan=False)
    frame['decision_score'] = 10
    assert build_numeric_review(frame.sample(frac=1, random_state=6), week_start=WEEK) == report


def test_holdout_cannot_change_subset_choice_or_coefficients():
    prices = panel()
    old = build_numeric_review(prices, week_start=WEEK)
    prices.loc[prices.day == WEEK, 'close'] = 200 - prices.loc[prices.day == WEEK, 'close']
    new = build_numeric_review(prices, week_start=WEEK)
    before, after = old['groups'][0], new['groups'][0]
    assert before['trials'] == after['trials']
    assert before['leader']['coefficients'] == after['leader']['coefficients']
    assert before['leader']['holdout_net_pct'] > 0 > after['leader']['holdout_net_pct']
    # Only the next week's shadow refit may use the now-completed holdout.
    assert before['shadow']['coefficients'] != after['shadow']['coefficients']


def test_missing_end_of_week_is_retryable_and_constant_features_are_not_selected():
    prices = panel()
    prices['value'] = 0.2
    report = build_numeric_review(prices, week_start=WEEK)
    one = report['groups'][0]
    assert all(t['status'] == 'insufficient' for t in one['trials'] if 'value' in t['features'])
    missing = prices[prices.day != WEEK + timedelta(days=4)]
    incomplete = build_numeric_review(missing, week_start=WEEK)
    assert incomplete['summary']['status'] == 'insufficient'
    assert incomplete['coverage']['undercovered_sessions']['KOSPI'] == {'2026-12-11': 0}
    assert 'KOSPI' not in report['coverage']['undercovered_sessions']
    with pytest.raises(ValueError):
        build_numeric_review(prices, week_start=WEEK + timedelta(days=1))


def test_frozen_replay_uses_only_the_actual_locked_symbols_and_an_unbroken_price_path():
    prices = panel()
    old = build_numeric_review(prices, week_start=WEEK)
    prices.loc[prices.day <= WEEK + timedelta(days=4), 'r20'] = np.nan
    next_week = WEEK + timedelta(days=7)
    report = build_numeric_review(prices, week_start=next_week, previous_review=old)
    first = report['summary']['forward'][0]
    assert first['status'] == 'measured'
    assert first['net_pct'] == pytest.approx(3 - 0.51)
    assert first['excess_pp'] == pytest.approx(6)
    assert first['stress_pct'] == pytest.approx(3 - 1.51)
    prices = prices[~((prices.day == next_week) & (prices.symbol == '000030'))]
    gap = build_numeric_review(prices, week_start=next_week, previous_review=old)
    assert gap['summary']['forward'][0]['status'] == 'unresolved'
    with pytest.raises(ValueError):
        build_numeric_review(prices, week_start=WEEK, previous_review=old)


def test_weekly_sign_screen_accounts_for_multiplicity_and_excludes_fragile_edges():
    from app.analytics.numeric_regression import diagnostics

    week = {
        'excess_pp': 1.0,
        'rank_ic': 0.5,
        'net_pct': 2.0,
        'stress_pct': 1.0,
        'positions': 4,
        'error': 1.0,
        'null_error': 4.0,
    }
    for count in (8, 13):
        assert diagnostics(('r5',), [week] * count, count)['status'] == 'hold'
    accepted = diagnostics(('r5',), [week] * 14, 14)
    assert accepted['adjusted_p'] == pytest.approx(774 / 2**14)
    assert accepted['status'] == 'candidate'
    assert diagnostics(('r5',), [week] * 14, 15)['status'] == 'hold'
    assert diagnostics(('r5',), [{**week, 'stress_pct': -0.2}] * 14, 14)['status'] == 'hold'


def test_one_deep_week_blocks_a_model_even_if_the_mean_is_positive():
    from app.analytics.numeric_regression import diagnostics

    good = {
        'excess_pp': 1.0,
        'rank_ic': 0.4,
        'net_pct': 2.0,
        'stress_pct': 1.0,
        'positions': 6,
        'error': 1.0,
        'null_error': 2.0,
    }
    drawdown = {**good, 'net_pct': -4.0, 'stress_pct': -5.0}
    row = diagnostics(('r5',), [good] * 15 + [drawdown], 16)
    assert row['max_drawdown_pct'] == pytest.approx(4)
    assert row['status'] == 'hold'


def test_successful_shadow_validation_remains_advisory_and_future_prices_cannot_change_it():
    prices = panel(weeks=23)
    first = build_numeric_review(prices, week_start=WEEK)
    assert first['summary']['reviewable'] > 0
    assert first['advisory_only'] and first['protocol']['live_promotion'] is False
    prices.loc[prices.day > WEEK + timedelta(days=4), 'close'] = 90.0
    assert first == build_numeric_review(prices, week_start=WEEK)


def test_market_calculations_are_independent():
    left, right = panel(market='KOSPI'), panel(market='KOSDAQ')
    right.symbol = '1' + right.symbol.str[1:]
    right.r5 = -right.r5
    joined = build_numeric_review(pd.concat([left, right]), week_start=WEEK)
    assert joined['summary']['tested'] == 774
    pi, dq = joined['groups'][0], joined['groups'][3]
    assert pi['leader']['coefficients']['r5'] > 0 > dq['leader']['coefficients']['r5']


def test_missing_midweek_cannot_be_mistaken_for_a_complete_week():
    prices = panel()
    report = build_numeric_review(prices[prices.day != WEEK + timedelta(days=2)], week_start=WEEK)
    assert report['summary']['status'] == 'insufficient'
