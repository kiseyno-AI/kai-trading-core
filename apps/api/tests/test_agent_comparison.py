from dataclasses import replace
from datetime import UTC, date, datetime, timedelta
from typing import Any

import pytest

from app.analytics.agent_comparison import (
    Book,
    Candidate,
    compare,
    entry_window,
    mark_window,
    sessions_for,
)

D = date(2026, 12, 24)


def test_observation_windows_follow_krx_sessions_including_holiday():
    assert sessions_for(D, 3) == (D, date(2026, 12, 28), date(2026, 12, 29))
    assert entry_window(D) == (datetime(2026, 12, 24, 0, 5, tzinfo=UTC), datetime(2026, 12, 24, 0, 10, tzinfo=UTC))
    assert mark_window(D) == (datetime(2026, 12, 24, 6, 10, tzinfo=UTC), datetime(2026, 12, 24, 6, 20, tzinfo=UTC))
    with pytest.raises(ValueError):
        sessions_for(date(2026, 12, 25), 3)


def candidate(symbol='005930', session=D, bids=(9000, 8000, 11000)):
    t = entry_window(session)[0]
    entry = Book(t, t, 9990, 10000, 5000, 5000, symbol)
    marks = tuple(
        Book(mark_window(day)[0], mark_window(day)[0], bid, bid + 10, 5000, 5000, symbol)
        for day, bid in zip(sessions_for(session, len(bids)), bids)
    )
    return Candidate(symbol, session, t - timedelta(hours=3), 1, 1, 1, 1, 1, entry, marks)


def run(*rows, **options):
    defaults: dict[str, Any] = {'role': 'short-term-decider', 'horizon': 3, 'as_of': datetime(2026, 12, 29, 7, tzinfo=UTC)}
    return compare(rows, **(defaults | options))


def test_allocation_is_the_only_difference_and_daily_mark_includes_liquidation_cost():
    high_numeric = candidate()
    high_summary = replace(candidate('000660', bids=(9000, 8000, 9000)), numeric=0, eod=2)
    result = run(high_numeric, high_summary)
    assert result['completed_cohorts'] == 1
    assert result['pending'] == []
    assert {f['entry_price'] for f in result['fills']} == {10000}
    winner = next(f for f in result['fills'] if f['symbol'] == '005930')
    assert winner['exit_price'] == 11000
    assert winner['quantities']['N'] > winner['quantities']['NE'] == winner['quantities']['EQ']
    assert winner['quantities']['NS-E'] > winner['quantities']['NS']
    arms = result['arms']
    assert arms['N']['return_pct'] > 0 > arms['NE']['return_pct']
    assert arms['NE']['excess_vs_numeric_pp'] < 0
    assert arms['N']['trades'] == 2
    assert 9_953_000 < arms['EQ']['net_equity_krw'] < 9_955_000
    assert -18.5 < arms['EQ']['mdd_pct'] < -18
    assert arms['N']['excess_vs_numeric_pp'] == 0
    assert run(high_summary, high_numeric) == result


def test_no_late_quote_can_remove_only_one_losing_name_or_reallocate_its_capacity():
    winner = candidate()
    loser = candidate('000660', bids=(8000, 7000, 6000))
    partial = replace(loser, marks=(*loser.marks[:2], None))
    result = run(winner, partial)
    assert not result['fills']
    assert result['pending'][0]['reason'] == 'incomplete_marks'
    assert result['completed_cohorts'] == 0
    assert result['arms']['N']['return_pct'] is None
    assert result['arms']['EQ']['mdd_pct'] is None
    scarce = replace(loser, marks=(*loser.marks[:2], replace(loser.marks[-1], bid_size=1)))
    assert run(winner, scarce)['pending'][0]['reason'] == 'exit_depth'
    one = replace(scarce, entry=replace(scarce.entry, ask_size=1))
    filled = run(winner, one)
    assert filled['completed_cohorts'] == 1
    assert filled['fills'][0]['quantities']['N'] == 1
    assert filled['fills'][1]['quantities'] == run(winner, loser)['fills'][1]['quantities']


def test_only_fully_elapsed_nonoverlapping_windows_count():
    today = candidate()
    later = candidate(session=date(2026, 12, 28))
    assert run(today, as_of=today.marks[-1].received)['pending'][0]['reason'] == 'immature'
    assert run(replace(today, marks=()), later)['excluded'] == {'overlap': 1}
    result = run(today, later)
    assert result['excluded'] == {'overlap': 1}
    assert result['completed_cohorts'] == 1
    assert result['arms'] == run(today)['arms']


@pytest.mark.parametrize('horizon', [5, 20, 60])
def test_signal_horizon_uses_every_session_even_when_mark_count_looks_correct(horizon):
    row = candidate(bids=(9000,) * horizon)
    args = {'role': 'signal-decider', 'horizon': horizon, 'as_of': row.marks[-1].received + timedelta(hours=1)}
    assert run(row, **args)['completed_cohorts'] == 1
    marks = (row.marks[1], *row.marks[1:])
    assert run(replace(row, marks=marks), **args)['pending'][0]['reason'] == 'incomplete_marks'


@pytest.mark.parametrize('change', [
    {'ask': 9990}, {'bid': 9900.0}, {'ask_size': 0}, {'bid_size': True},
    {'symbol': '000660'}, {'ask': 10001}, {'as_of': entry_window(D)[0].replace(tzinfo=None)},
    {'received': entry_window(D)[0] + timedelta(seconds=4)},
    {'received': entry_window(D)[0] - timedelta(seconds=1)},
    {'as_of': entry_window(D)[1], 'received': entry_window(D)[1]},
])
def test_bad_entry_leaves_that_slot_in_cash_without_reranking(change):
    row = candidate()
    other = replace(candidate('000660'), numeric=0)
    result = run(replace(row, entry=replace(row.entry, **change)), other)
    assert result['excluded'] == {'invalid_entry': 1}
    assert result['fills'] == run(row, other)['fills'][:1]


def test_invalid_inputs_and_tied_duplicates_cannot_affect_ranking():
    row = candidate()
    late = replace(row, symbol='000660', decision_at=entry_window(D)[0] - timedelta(minutes=5))
    assert run(row, late)['excluded'] == {'unavailable_decision': 1}
    assert run(row, late)['fills'] == run(row)['fills']
    assert run(replace(row, entry=None))['excluded'] == {'invalid_entry': 1}
    assert run(replace(row, numeric=float('nan')))['excluded'] == {'invalid_signal': 1}
    assert run(replace(row, decider=float('inf')))['excluded'] == {'invalid_signal': 1}
    assert run(row, capital_krw=5000)['excluded'] == {'unaffordable': 1}
    with pytest.raises(ValueError):
        run(row, replace(row, numeric=3))
    with pytest.raises(ValueError):
        run(row, horizon=5)
    with pytest.raises(ValueError):
        run(row, as_of=datetime(2027, 1, 1))
    with pytest.raises(ValueError):
        run(row, capital_krw=-1)


def test_missing_summary_is_neutral_and_reported_and_ties_are_symmetric():
    result = run(replace(candidate(), eod=None), candidate('000660'))
    assert result['missing'] == {'eod': 1}
    assert result['arms']['NE'] == result['arms']['EQ']
    assert set(result['arms']) == {'EQ', 'N', 'NE', 'NT', 'NF', 'NS', 'NS-E', 'NS-T', 'NS-F', 'D', 'ND', 'NSD'}
    assert result['causal'] is False


def test_money_reused_only_after_exit_and_drawdown_includes_prior_peak():
    first = candidate(bids=(12000, 11000, 11000))
    second = candidate(session=date(2026, 12, 30), bids=(8500, 9000, 10000))
    later = run(first, second, as_of=datetime(2027, 1, 8, tzinfo=UTC))
    assert later['completed_cohorts'] == 2
    assert later['fills'][0] == run(first)['fills'][0]
    assert later['fills'][1]['quantities']['N'] > later['fills'][0]['quantities']['N']
    assert later['arms']['N']['mdd_pct'] < -19


def test_entry_diagnostics_are_independent_of_later_mark_gaps_and_timestamps_are_auditable():
    names = (candidate('000001'), candidate('000002'), replace(candidate('000003'), entry=None))
    partial = run(names[0], replace(names[1], marks=(None,)), names[2])
    assert partial['excluded'] == {'invalid_entry': 1}
    assert partial['pending'] == [{'session': str(D), 'reason': 'incomplete_marks', 'rows': 2}]
    assert not partial['fills']
    complete = run(*names)
    assert complete['excluded'] == partial['excluded']
    assert complete['fills'][0]['entry_at'] == names[0].entry.received.isoformat()
    assert complete['fills'][0]['exit_at'] == names[0].marks[-1].received.isoformat()


@pytest.mark.parametrize('value', [None, 1.0])
def test_absent_or_constant_advice_cannot_get_credit_for_equal_weighting(value):
    a = replace(candidate(), eod=value, decider=value)
    b = replace(candidate('000660', bids=(9000, 8000, 8000)), numeric=0, eod=value, decider=value)
    result = run(a, b)
    assert result['arms']['N'] != result['arms']['EQ']
    assert result['arms']['NE'] == result['arms']['N'] == result['arms']['ND']
    assert result['varying_cohorts']['decider'] == 0
    assert result['varying_cohorts']['numeric'] == 1
