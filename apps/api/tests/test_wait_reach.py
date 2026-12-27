from datetime import UTC, datetime, timedelta

import pytest

from app.analytics.wait_payoff_replay import QuoteEntry
from app.analytics.wait_reach import prior_moves

NOW = datetime(2026, 12, 22, 0, tzinfo=UTC)
ROW = {
    'source_snapshot_id': 1,
    'symbol': '005930',
    'decision_agent_name': 'short-term-decider',
    'holding_horizon_sessions': 3,
    'entry_session': '2026-12-22',
    'source_day': '2026-12-21',
    'source_created_at': NOW.isoformat(),
    'trigger_price': 10000,
    'stop_loss_price': 9700,
    'target_price': 11000,
    'chase_limit_price': 10100,
    'buy_direction': 'at_or_above',
    'horizon_end_at': '2026-12-24T15:30:00+09:00',
}


def test_previous_excursions_require_published_contiguous_bars_and_exclude_future_prices():
    days = [(NOW - timedelta(days=d)).date().isoformat() for d in range(70, -1, -1)]
    daily = {d: (10000, 10100, 9900, 10000, NOW) for d in days}
    daily[days[-1]] = (10000, 12000, 9900, 10000, NOW)
    assert prior_moves(ROW, 200, days, daily) == [0.5] * 18
    daily[days[-2]] = (*daily[days[-2]][:4], NOW + timedelta(seconds=10))
    assert len(prior_moves(ROW, 200, days, daily)) == 17
    del daily[days[-3]]
    assert len(prior_moves(ROW, 200, days, daily)) == 17
    assert prior_moves(ROW, 600, days, daily) == []


def test_range_cap_is_optional_and_does_not_raise_target_or_change_the_original_stop():
    from app.analytics.wait_reach import capped

    assert capped(ROW, 500, [0.51] * 11, 0.75) == ROW
    assert capped(ROW, 500, [3.0] * 20, 0.75) == ROW
    assert capped(ROW, 500, [0.51] * 20, 0.75) == ROW | {'target_price': 10250}


def test_only_strictly_later_high_is_evidence_of_reaching_a_target_after_being_stopped():
    from app.analytics.wait_reach import resolved

    dates = ['2026-12-22', '2026-12-23', '2026-12-24']
    bars = {(ROW['symbol'], d): (10000, 10500, 9900, 10400) for d in dates}
    bars[ROW['symbol'], dates[0]] = (10500, 11600, 9900, 10200)
    bars[ROW['symbol'], dates[1]] = (10000, 11100, 9600, 10100)
    example = QuoteEntry(10000, 5)
    assert resolved(ROW, dates, bars, example) == ('stop_first', False, 2)
    bars[ROW['symbol'], dates[2]] = (10400, 11000, 10200, 10700)
    assert resolved(ROW, dates, bars, example) == ('stop_first', True, 2)
    assert resolved(ROW, dates[:-1], bars, example) is None


def test_exit_only_counterfactual_keeps_identical_entry_even_if_new_target_fails_ratio():
    from app.analytics.wait_pricing_replay import paired_entries
    from app.analytics.wait_quote_tape import Book

    later = NOW + timedelta(seconds=10)
    path = [
        Book(ROW['symbol'], NOW, NOW, 9990, 10000, 20, 10),
        Book(ROW['symbol'], later, later, 10250, 10260, 20, 10),
    ]
    revised = ROW | {'target_price': 10250}
    assert paired_entries([revised], None, path) == {}
    assert paired_entries([ROW], None, path)[1].exit_for(1) is None
    assert paired_entries([ROW], None, path, exit_targets={1: 10250})[1].exit_for(1) == (10250, 'target_first')
    assert paired_entries([ROW], None, path, allow_book=lambda row, book: book.pressure is True) == {}


def test_paper_scaling_reduces_funded_units_before_depth_and_never_expands_authority():
    from app.analytics.wait_payoff_replay import portfolio

    day = ROW['entry_session']
    bars = {(ROW['symbol'], day): (10000, 10500, 9850, 10400)}

    def run(fraction, depth):
        return portfolio([ROW], [day], bars, asks={1: QuoteEntry(10000, depth)}, size_weights={1: fraction})

    assert run(0.5, 200)['return_pct'] == pytest.approx(run(1, 49)['return_pct'])
    assert run(0.5, 2)['return_pct'] == pytest.approx(run(1, 2)['return_pct'])
    assert run(0, 200)['entries'] == 0
    with pytest.raises(ValueError):
        run(1.01, 200)


def test_target_too_far_even_when_historical_cap_would_violate_entry_price_order():
    from app.analytics.wait_reach import far

    assert far(ROW, ROW['trigger_price'], 500, [0.1] * 20) is True
    assert far(ROW, ROW['trigger_price'], 500, [0.1] * 11) is None
    assert far(ROW, ROW['trigger_price'], 500, [0.1] * 15 + [2] * 5) is False


def test_study_keeps_the_first_ask_and_distinguishes_missing_flow_from_negative():
    from app.analytics.wait_quote_tape import Book
    from app.analytics.wait_reach_replay import compare, trigger_check

    dates = ['2026-12-22', '2026-12-23', '2026-12-24']
    bars = {(ROW['symbol'], d): (10000, 10500, 9900, 10400) for d in dates}
    later = NOW + timedelta(seconds=10)
    path = [
        Book(ROW['symbol'], NOW, NOW, 9990, 10000, 20, 10),
        Book(ROW['symbol'], later, later, 10090, 10100, 20, 10, True),
    ]
    results = compare(
        [ROW],
        dates,
        bars,
        {1: 950},
        {1: QuoteEntry(10000, 10)},
        {1: {'entry': {'price_received_at': NOW.isoformat()}, 'events': []}},
        {dates[0]: path},
        {1: []},
        {1: None},
    )['results']
    assert results['within_atr']['paired']['entries'] == 0
    assert results['original']['paired']['return_pct'] == results['pressure_if_known']['paired']['return_pct']
    assert results['original']['paired']['return_pct'] > results['pressure_required']['paired']['return_pct']
    assert results['probability_size']['paired']['return_pct'] == results['original']['paired']['return_pct']
    assert trigger_check(ROW | {'target_price': 10600}) == {'gross': True, 'net_one_tick': False}


def test_reach_comparison_only_pairs_same_session_and_similar_stop_distances():
    from app.analytics.wait_reach_replay import diagnostics

    dates = ['2026-12-22', '2026-12-23', '2026-12-24']
    bars = {(ROW['symbol'], d): (10000, 10600, 9900, 10400) for d in dates}
    near = ROW | {'target_price': 10500}
    far = ROW | {'source_snapshot_id': 2}
    quotes = {1: QuoteEntry(10000, 10), 2: QuoteEntry(10000, 10)}

    def matched(other):
        return diagnostics([near, other], dates, bars, quotes, {1: 800, 2: 800}, {1: [], 2: []})['matched']

    assert matched(far) == {'days': 1, 'near_wins': 1, 'near_loss': 0, 'mean_difference_pp': 100}
    assert matched(far | {'stop_loss_price': 9500})['days'] == 0
