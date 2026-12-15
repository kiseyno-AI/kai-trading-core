from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

from app.agent_context.wait_paper_ledger import WaitPaperLedger
from app.analytics.weekly_portfolio_replay import exclusion_reason, replay_exclusion, replay_week

MONDAY = date(2026, 12, 7)
OPEN = datetime(2026, 12, 7, tzinfo=timezone.utc)
SIGNAL = 'signal-decider'
SHORT = 'short-term-decider'


def closed(root, key=1, *, role=SIGNAL, score=6, symbol='130580', start=1, end=3,
           ask_size=10, bid_size=10, sell='110'):
    ledger = WaitPaperLedger(root, persist=False)
    watch = SimpleNamespace(
        decision_snapshot_id=key, decision_agent_name=role, symbol=symbol,
        source_market_date='2026-12-04', observed_at=OPEN.isoformat(),
        trigger_price='100', buy_direction='at_or_below', chase_limit_price='103',
        target_price='110', stop_loss_price='90', quantity='10', quantity_source='core_plan',
        round_trip_cost_bps='50', confidence_score_10=str(score),
    )
    ledger.configure(MONDAY, [watch], now=OPEN)
    entry, exit_at = OPEN + timedelta(seconds=start), OPEN + timedelta(seconds=end)
    ledger.observe_ask(symbol, '100', ask_size, price_as_of=entry, received_at=entry, source='kis_ask')
    ledger.observe_bid(symbol, sell, bid_size, price_as_of=exit_at, received_at=exit_at, source='kis_bid')
    return ledger.history(MONDAY)[0]


def test_adjacent_band_relaxes_one_role_at_a_time_on_frozen_partial_fill(tmp_path):
    row = closed(tmp_path, score=5.5, ask_size=3)
    result = replay_week([row], week_start=MONDAY, starting_cash_krw=1000)
    assert result['promotion_allowed'] is False
    assert result['eligible_count'] == 1
    scenarios = result['scenarios']
    assert scenarios['baseline']['executed_count'] == scenarios[SHORT]['executed_count'] == 0
    assert scenarios[SIGNAL]['executed_count'] == 1
    # Three shares earn 30 KRW less 1.575 KRW in costs on the two legs.
    assert scenarios[SIGNAL]['net_return_pct'] == 2.8425
    assert scenarios['hindsight_winners_only']['net_return_pct'] == 2.8425


def test_cash_includes_buy_cost_and_recycles_only_after_observed_exit(tmp_path):
    early = closed(tmp_path, 1, start=1, end=3, sell='90')
    overlap = closed(tmp_path, 2, role=SHORT, start=3, end=6)
    later = closed(tmp_path, 3, role=SHORT, start=4, end=6, ask_size=3)
    report = replay_week([later, overlap, early], week_start=MONDAY, starting_cash_krw=1100)
    assert replay_week([early, overlap, later], week_start=MONDAY, starting_cash_krw=1100) == report
    baseline = report['scenarios']['baseline']
    assert baseline['executed_count'] == 2
    assert baseline['blocked_counts'] == {'cash': 1}
    # First trade loses 104.75 net, later trade earns 28.425.
    assert baseline['net_return_pct'] == -6.938636
    assert report['scenarios']['hindsight_winners_only']['blocked_counts']['non_winner'] == 1
    no_fee_budget = replay_week([early], week_start=MONDAY, starting_cash_krw=1000)
    assert no_fee_budget['scenarios']['baseline']['executed_count'] == 0


@pytest.mark.parametrize('ask_size, bid_size, count, blocked, gain', [
    (10, 10, 1, {'shared_ask_depth': 1}, 1.895),
    (20, 20, 2, {}, 3.79),
    (20, 10, 1, {'shared_bid_depth': 1}, None),
])
def test_two_roles_share_displayed_liquidity_even_on_delayed_duplicate_quote(
    tmp_path, ask_size, bid_size, count, blocked, gain,
):
    one = closed(tmp_path, ask_size=ask_size, bid_size=bid_size)
    two = closed(tmp_path, 2, role=SHORT, ask_size=ask_size, bid_size=bid_size)
    two['entry']['price_received_at'] = (OPEN + timedelta(seconds=2)).isoformat()
    result = replay_week([two, one], week_start=MONDAY, starting_cash_krw=5000)
    base = result['scenarios']['baseline']
    assert base['executed_count'] == count
    assert base['blocked_counts'] == blocked
    assert base['net_return_pct'] == gain
    assert base['unresolved_count'] == int(gain is None)


def test_alternative_score_never_falls_back_to_confidence(tmp_path):
    row = closed(tmp_path, score=10)
    result = replay_week([row], week_start=MONDAY, starting_cash_krw=2000, score_field='entry_score_10')
    assert result['score_field'] == 'entry_score_10'
    assert result['scenarios']['baseline']['blocked_counts'] == {'unknown_score': 1}
    assert result['scenarios']['baseline']['net_return_pct'] is None
    assert result['scenarios']['all_eligible']['net_return_pct'] == 4.7375
    row['entry_score_10'] = 5.6
    scored = replay_week([row], week_start=MONDAY, starting_cash_krw=2000, score_field='entry_score_10')
    assert scored['scenarios'][SIGNAL]['executed_count'] == 1
    assert scored['scenarios']['baseline']['executed_count'] == 0


@pytest.mark.parametrize('field, update, reason', [
    (None, {'coverage': 'incomplete'}, 'incomplete_path'),
    (None, {'status': 'open', 'exit': None}, 'not_closed'),
    (None, {'market_date': '2026-12-04'}, 'outside_cohort'),
    ('entry', {'kind': 'trade', 'execution_model': 'trade_touch_simulation'}, 'unverified_liquidity'),
    ('exit', {'liquidity_verified': False}, 'unverified_liquidity'),
    ('exit', {'size': 1}, 'invalid_quantity'),
    ('entry', {'quantity': 1}, 'invalid_quantity'),
    ('entry', {'requested_quantity': '100'}, 'invalid_quantity'),
    ('entry', {'price': '1e999999'}, 'unverified_net_pnl'),
    ('exit', {'price_received_at': '2026-12-07T09:00:05'}, 'invalid_time'),
    ('entry', {'price_as_of': '2026-12-07T08:59:29+09:00'}, 'invalid_time'),
    ('exit', {'price_as_of': '2026-12-07T09:00:00+09:00'}, 'invalid_time'),
    ('exit', {'price_as_of': '2026-12-12T00:10:00+09:00',
              'price_received_at': '2026-12-12T00:10:00+09:00'}, 'invalid_time'),
    (None, {'round_trip_cost_bps': None}, 'unverified_net_pnl'),
    (None, {'realized_net_pnl_krw': '100'}, 'unverified_net_pnl'),
    (None, {'decision_snapshot_id': True}, 'invalid_identity'),
])
def test_incomplete_evidence_never_makes_zero_return(tmp_path, field, update, reason):
    row = closed(tmp_path)
    assert exclusion_reason(row, week_start=MONDAY) is None
    (row[field] if field else row).update(update)
    assert exclusion_reason(row, week_start=MONDAY) == reason
    result = replay_week([row], week_start=MONDAY, starting_cash_krw=2000)
    assert result['excluded_counts'] == {reason: 1}
    assert result['eligible_count'] == 0
    assert all(scenario['net_return_pct'] is None for scenario in result['scenarios'].values())


def test_duplicate_decisions_are_quarantined_before_scoring(tmp_path):
    row = closed(tmp_path)
    result = replay_week([row, dict(row, confidence_score_10='4.2')], week_start=MONDAY, starting_cash_krw=2000)
    assert result['eligible_count'] == 0
    assert result['excluded_counts'] == {'duplicate_decision': 2}


@pytest.mark.parametrize('overrides', [
    {'starting_cash_krw': 0}, {'starting_cash_krw': True}, {'starting_cash_krw': float('inf')},
    {'week_start': MONDAY + timedelta(days=1)}, {'score_field': 'realized_net_pnl_krw'},
    {'baseline_min_score': 'NaN'}, {'baseline_min_score': -1},
])
def test_empty_input_cannot_bypass_invalid_scenario_settings(overrides):
    options = {'week_start': MONDAY, 'starting_cash_krw': 1000, **overrides}
    with pytest.raises(ValueError):
        replay_week([], **options)


def test_sell_quote_must_follow_available_ask_and_score_must_be_frozen(tmp_path):
    row = closed(tmp_path, end=5)
    row['confidence_score_10'] = 8
    assert exclusion_reason(row, week_start=MONDAY) == 'unknown_score'
    row['exit']['price_as_of'] = (OPEN + timedelta(seconds=2)).isoformat()
    row['entry']['price_received_at'] = (OPEN + timedelta(seconds=3)).isoformat()
    assert exclusion_reason(row, week_start=MONDAY) == 'invalid_time'


@pytest.mark.parametrize('change', [
    {'target_price': '120'}, {'chase_limit_price': '99'}, {'chase_limit_price': None},
    {'buy_direction': 'other'}, {'trigger_price': '99'},
    {'buy_direction': 'at_or_above', 'trigger_price': '101'},
    {'trigger_price': '105', 'stop_loss_price': '100'},
    {'buy_direction': 'at_or_above', 'trigger_price': '95', 'target_price': '100'},
    {'exit_status': 'stop'}, {'status': 'stop_exited', 'exit_status': 'stop'},
])
def test_consistent_pnl_is_insufficient_when_frozen_price_rules_disagree(tmp_path, change):
    row = dict(closed(tmp_path), **change)
    assert exclusion_reason(row, week_start=MONDAY) == 'invalid_price_path'
    report = replay_week([row], week_start=MONDAY, starting_cash_krw=2000)
    assert report['eligible_count'] == 0


def test_directional_thresholds_include_equality_but_dates_require_canonical_form(tmp_path):
    row = dict(closed(tmp_path, sell='89'), buy_direction='at_or_above', chase_limit_price='100')
    assert exclusion_reason(row, week_start=MONDAY) is None
    assert exclusion_reason(dict(row, stop_loss_price='88'), week_start=MONDAY) == 'invalid_price_path'
    assert exclusion_reason(dict(row, market_date='20261207'), week_start=MONDAY) == 'invalid_time'


def test_exclusion_keeps_the_other_role_and_reprices_both_legs(tmp_path):
    signal = closed(tmp_path, sell='90')
    short = closed(tmp_path, key=2, role=SHORT, start=4, end=6)
    result = replay_exclusion([short, signal], excluded_ids={1}, week_start=MONDAY,
                              starting_cash_krw=5000, extra_cost_bps=100)
    # Base P&Ls +94.75 and -104.75 become +84.25 and -114.25 at 150 bps.
    assert result == {
        'baseline_pct': -0.2, 'candidate_pct': 1.895,
        'stress_baseline_pct': -0.6, 'stress_candidate_pct': 1.685,
    }


def test_exclusion_can_stay_in_cash_only_with_a_fundable_baseline_even_under_stress(tmp_path):
    row = closed(tmp_path)
    options = dict(week_start=MONDAY, extra_cost_bps=100, excluded_ids={1})
    funded = replay_exclusion([row], starting_cash_krw=1008, **options)
    assert funded['candidate_pct'] == funded['stress_candidate_pct'] == 0.0
    # The purchase costs 1002.5 normally, 1007.5 under stress.
    with pytest.raises(ValueError):
        replay_exclusion([row], starting_cash_krw=1007, **options)


@pytest.mark.parametrize('ask_size, bid_size', [(10, 20), (20, 10)])
def test_exclusion_cannot_credit_an_unfillable_baseline(tmp_path, ask_size, bid_size):
    rows = [closed(tmp_path, key=k, ask_size=ask_size, bid_size=bid_size) for k in (1, 2)]
    with pytest.raises(ValueError):
        replay_exclusion(rows, excluded_ids={2}, week_start=MONDAY,
                         starting_cash_krw=5000, extra_cost_bps=100)


@pytest.mark.parametrize('change', [
    {'paper_trades': []}, {'paper_trades': [None]}, {'excluded_ids': {2}},
    {'excluded_ids': {True}}, {'excluded_ids': [1]}, {'starting_cash_krw': True},
    {'week_start': MONDAY + timedelta(days=1)}, {'extra_cost_bps': True},
    {'extra_cost_bps': -1}, {'extra_cost_bps': 19950},
])
def test_exclusion_requires_a_valid_cohort_and_costs(tmp_path, change):
    options = dict(paper_trades=[closed(tmp_path)], week_start=MONDAY, starting_cash_krw=5000,
                   extra_cost_bps=100, excluded_ids={1})
    with pytest.raises(ValueError):
        replay_exclusion(**{**options, **change})


def test_exclusion_cannot_drop_duplicates_or_open_positions_even_if_excluded(tmp_path):
    row = closed(tmp_path)
    options = dict(week_start=MONDAY, starting_cash_krw=5000, extra_cost_bps=100)
    assert replay_exclusion([row], excluded_ids=set(), **options)['candidate_pct'] == 1.895
    for bad in (closed(tmp_path, start=4, end=6), dict(row, decision_snapshot_id=2, status='open')):
        with pytest.raises(ValueError):
            replay_exclusion([row, bad], excluded_ids={bad['decision_snapshot_id']}, **options)


def test_candidate_cannot_spend_proceeds_from_an_excluded_trade(tmp_path):
    rows = [closed(tmp_path, 1, start=1, end=2),
            closed(tmp_path, 2, start=3, end=5, sell='90'),
            closed(tmp_path, 3, start=6, end=8)]
    options = dict(week_start=MONDAY, starting_cash_krw=1050, extra_cost_bps=100)
    assert replay_exclusion(rows, excluded_ids=set(), **options)['stress_baseline_pct'] > 0
    with pytest.raises(ValueError):
        replay_exclusion(rows, excluded_ids={1}, **options)


def test_paired_replay_rejects_nonfinite_portfolio_returns(tmp_path):
    row = closed(tmp_path, sell='1e400')
    with pytest.raises(ValueError):
        replay_exclusion([row], excluded_ids=set(), week_start=MONDAY,
                         starting_cash_krw=5000, extra_cost_bps=100)
