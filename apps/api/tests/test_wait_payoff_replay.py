import pytest

from app.analytics.numeric_costs import PaperCosts
from app.analytics.wait_payoff_replay import calibration


def test_calibration_counts_net_wins_and_timeout_separately_from_target_hits():
    rows = [
        {'score': 4.4, 'outcome': outcome, 'entry_price': 100, 'exit_price': exit_price}
        for outcome, exit_price in [('target_first', 110), ('stop_first', 95), ('timeout', 100.1)]
    ]
    rows.extend([{'score': 4.9, 'outcome': 'not_entered'}, {'score': 4.1, 'outcome': 'censored'}])
    band = calibration(rows)['4']
    assert band['entries'] == 3
    assert band['net_wins'] == 1
    assert band['target_first'] == band['stop_first'] == band['timeout'] == 1
    assert band['mean_score'] == pytest.approx(4.4)
    assert band['net_pct'] == pytest.approx((305.1 / 3) * PaperCosts().multiplier() - 100)


def test_break_even_at_worst_executable_price_and_no_overwriting_historical_fill():
    from app.analytics.wait_payoff_replay import break_even

    plan = {
        'trigger_price': 27000,
        'chase_limit_price': 27500,
        'target_price': 28500,
        'stop_loss_price': 26400,
        'buy_direction': 'at_or_below',
        'entry_price': 26500,
    }
    assert break_even(plan) == pytest.approx((27000 / PaperCosts().multiplier() - 26400) / 2100)
    assert break_even(plan | {'buy_direction': 'at_or_above'}) > 0.58
    assert plan['entry_price'] == 26500
    with pytest.raises(ValueError):
        break_even(plan | {'stop_loss_price': 27500})


def plan(**overrides):
    return {
        'source_snapshot_id': 999,
        'decision_agent_name': 'short-term-decider',
        'symbol': '005930',
        'source_day': '2026-12-24',
        'source_created_at': '2026-12-24T18:00:00+09:00',
        'holding_horizon_sessions': 3,
        'horizon_end_at': '2026-12-30T15:30:00+09:00',
        'entry_session': '2026-12-28',
        'entry_session_open_at': '2026-12-28T09:00:00+09:00',
        'score': 4.4,
        'outcome': 'censored',
        'buy_direction': 'at_or_above',
        'trigger_price': 100,
        'chase_limit_price': 100,
        'target_price': 110,
        'stop_loss_price': 95,
        **overrides,
    }


def history():
    return [
        plan(
            source_snapshot_id=i,
            source_day=f'2026-11-{i:02}',
            source_created_at=f'2026-11-{i:02}T18:00:00+09:00',
            horizon_end_at='2026-12-01T15:30:00+09:00',
            outcome='target_first',
            entry_price=100,
            exit_price=110,
            outcome_known_at='2026-12-01T16:00:00+09:00',
        )
        for i in range(10, 22)
    ]


def test_decision_uses_only_comparable_fully_mature_history_and_never_the_future_fill():
    from app.analytics.wait_payoff_replay import forecast

    rows = history()
    result = forecast(plan(), rows)
    assert result['raw_positive'] and result['net_pct'] > 0
    assert result['dates'] == 12
    for override in [
        {'decision_agent_name': 'signal-decider'},
        {'holding_horizon_sessions': 1},
        {'score': 5.2},
        {'horizon_end_at': '2026-12-29T15:30:00+09:00'},
    ]:
        assert forecast(plan(), [r | override for r in rows])['net_pct'] is None
    assert forecast(plan(entry_price=96, outcome='stop_first'), rows) == result
    assert forecast(plan(), rows + [plan(source_snapshot_id=2000)]) == result
    assert forecast(plan(), rows[:-1] + [rows[-1] | {'outcome': 'censored'}])['net_pct'] is None


def test_early_profit_is_not_evidence_until_maturity_and_band_counts_dates_not_symbols():
    from app.analytics.wait_payoff_replay import forecast

    winners = history()
    assert forecast(plan(), winners[:2])['band_net_pct'] is None
    positive = forecast(plan(), winners)['band_net_pct']
    assert positive > 0
    clone = winners[0] | {'source_snapshot_id': 100, 'symbol': '001234'}
    assert forecast(plan(), winners + [clone])['band_net_pct'] == pytest.approx(positive)
    assert (
        forecast(plan(), [r | {'outcome_known_at': '2026-12-25T01:00:00+09:00'} for r in winners])['band_net_pct']
        is None
    )
    stopped = [r | {'outcome': 'stop_first', 'exit_price': 95} for r in winners]
    gap = [r | {'exit_price': 85} for r in stopped]
    assert forecast(plan(), gap)['band_net_pct'] < forecast(plan(), stopped)['band_net_pct'] < 0


def test_no_entry_after_gap_outside_chase_and_no_use_of_pre_entry_high():
    from app.analytics.wait_payoff_replay import entry_price, exit_price

    assert entry_price(plan(), (106, 108, 101, 105)) is None
    assert entry_price(plan(), (106, 108, 99, 105)) == 100
    assert entry_price(plan(buy_direction='at_or_below'), (94, 103, 90, 100)) is None
    assert exit_price(plan(), (112, 113, 99, 105), 100, '2026-12-28') is None
    assert exit_price(plan(), (110, 113, 94, 105), 100, '2026-12-28') == (95, 'stop_first')
    assert exit_price(plan(), (92, 96, 88, 95), 100, '2026-12-29') == (92, 'stop_first')
    assert exit_price(plan(), (98, 103, 96, 101), 100, '2026-12-30') == (101, 'timeout')


def test_account_reserves_before_touch_marks_carry_and_does_not_buy_twice():
    from app.analytics.wait_payoff_replay import portfolio

    first, second, third = days = ['2026-12-28', '2026-12-29', '2026-12-30']
    bars = {
        ('005930', first): (100, 105, 99, 104),
        ('005930', second): (92, 95, 90, 94),
        ('005930', third): (94, 99, 94, 98),
    }
    later = plan(entry_session=second, source_snapshot_id=1000)
    result = portfolio([plan(), later], days, bars)
    assert result['entries'] == result['stop_first'] == 1
    assert result['open'] == 0
    assert result['max_drawdown_pct'] > abs(result['return_pct']) > 0.8
    assert portfolio([plan()], days[:1], bars)['open'] == 1
    assert portfolio([], days, bars)['return_pct'] == 0
    assert portfolio([plan()], days, bars, stress=True)['return_pct'] < result['return_pct']
    with pytest.raises(ValueError, match='missing'):
        portfolio([plan()], days, {})


def test_observed_entry_cannot_claim_earlier_high_or_low_and_timed_bid_takes_priority():
    from app.analytics.wait_payoff_replay import QuoteEntry, portfolio

    day = '2026-12-28'
    bars = {('005930', day): (100, 111, 94, 104)}
    none = portfolio([plan()], [day], bars, asks={})
    assert none['entries'] == 0
    entry = QuoteEntry(100, 5)
    live = portfolio([plan()], [day], bars, asks={999: entry})
    assert live['open'] == 1
    assert live['ambiguous'] == 1
    small_bid = QuoteEntry(100, 5, (110, 'target_first'), 20, 8)
    larger = portfolio([plan()], [day], bars, asks={999: small_bid}, displayed=True)
    assert larger['open'] == 1 and larger['return_pct'] > live['return_pct']
    adverse = portfolio([plan()], [day], bars, asks={999: entry}, adverse=True)
    assert adverse['stop_first'] == 1
    bid = QuoteEntry(100, 5, (110, 'target_first'))
    resolved = portfolio([plan()], [day], bars, asks={999: bid}, adverse=True)
    assert resolved['target_first'] == 1 and resolved['return_pct'] > 0


def test_ask_requires_matching_identity_time_direction_and_positive_quantity():
    from app.analytics.wait_payoff_replay import QuoteEntry, quoted_entry

    entry = {
        'price_as_of': '2026-12-28T09:05:00+09:00',
        'price_received_at': '2026-12-28T09:05:01+09:00',
        'kind': 'ask',
        'execution_model': 'top_ask_simulation',
        'liquidity_verified': True,
        'size': 8,
        'price': '100',
        'quantity': '5',
        'requested_quantity': '5.00000000',
    }
    bid = entry | {
        'kind': 'bid',
        'execution_model': 'top_bid_simulation',
        'price': '94',
        'price_as_of': '2026-12-28T10:10:00+09:00',
        'price_received_at': '2026-12-28T10:10:01+09:00',
    }
    record = plan() | {
        'entry': entry,
        'exit': bid,
        'coverage': 'complete',
        'status': 'stop_exited',
        'tracking_started_at': '2026-12-28T09:02:00+09:00',
        'filled_quantity': '5',
        'quantity': '5.00000000',
        'source_market_date': '2026-12-24',
        'decision_snapshot_id': 999,
        'market_date': '2026-12-28',
    }
    bar = (100, 110, 94, 105)
    assert quoted_entry(plan(), record, bar) == QuoteEntry(100, 5, (94, 'stop_first'), 8, 8)
    for change in (
        {'tracking_started_at': '2026-12-28T09:10:00+09:00'},
        {'filled_quantity': 3},
        {'retrospective': True},
    ):
        assert quoted_entry(plan(), record | change, bar) is None
    for quote_change in (
        {'quantity': 5.9},
        {'size': 0},
        {'price': 99},
        {'price_received_at': '2026-12-28T09:10:00+09:00'},
    ):
        assert quoted_entry(plan(), record | {'entry': entry | quote_change}, bar) is None
    assert quoted_entry(plan(), record | {'decision_agent_name': 'signal-decider'}, bar) is None
    assert quoted_entry(plan(), record | {'exit': bid | {'size': 3}}, bar).same_day_exit is None


def test_origin_comparison_keeps_not_entered_cash_and_separates_unobserved_quotes():
    from app.analytics.wait_payoff_replay import compare

    rows = [
        plan(score=6, outcome='target_first', entry_price=100, exit_price=110),
        plan(score=4.4, symbol='000660', source_snapshot_id=1000, outcome='not_entered'),
    ]
    bars = {('005930', '2026-12-28'): (100, 112, 98, 111), ('000660', '2026-12-28'): (90, 99, 88, 95)}
    result = compare(rows, ['2026-12-28'], bars, {})
    assert result['six']['daily']['entries'] == 1
    assert result['six']['observed']['entries'] == 0
    assert result['raw']['daily']['entries'] == 1
    assert result['band']['daily']['entries'] == 0
    assert result['matched']['daily']['entries'] == 0


def test_missing_later_bar_cannot_censor_a_provably_missed_single_session_trigger():
    from app.analytics.wait_payoff_replay import verify_miss

    row = plan(censored_reason='missing_usable_horizon_bar')
    known = '2026-12-28T20:30:00+09:00'
    assert verify_miss(row, (102, 105, 101, 102), known)['outcome'] == 'not_entered'
    assert verify_miss(row, (101, 105, 100, 102), known)['outcome'] == 'censored'
    assert verify_miss(row, (98, 99, 96, 98), known)['outcome'] == 'not_entered'
    assert row['outcome'] == 'censored'


def test_late_miss_and_late_fill_are_indistinguishable_before_the_bar_arrives():
    from app.analytics.wait_payoff_replay import forecast

    unknown = history()[-1] | {'outcome_known_at': '2026-12-26T12:00:00+09:00'}
    before = forecast(plan(), history()[:-1] + [unknown | {'outcome': 'not_entered'}])
    after = forecast(plan(), history()[:-1] + [unknown | {'entry_price': 95.05}])
    assert before == after
    assert before['net_pct'] is None and before['band_net_pct'] is None


def test_observed_exit_matches_held_size_and_never_replays_the_entry_bid_on_later_days():
    from app.analytics.wait_payoff_replay import QuoteEntry, observed_exit

    entry_day, later, last = '2026-12-28', '2026-12-29', '2026-12-30'
    prices = (100, 112, 93, 104)
    book = QuoteEntry(100, 8, exit_bids=((4, 111, 'target_first'),))
    assert observed_exit(plan(), prices, 100, entry_day, book, 4) == ((111, 'target_first'), False)
    assert observed_exit(plan(), prices, 100, entry_day, book, 5) == (None, True)
    assert observed_exit(plan(), prices, 100, entry_day, book, 5, adverse=True) == ((95, 'stop_first'), True)
    assert observed_exit(plan(), prices, 100, entry_day, None, 4) == ((95, 'stop_first'), False)
    assert observed_exit(plan(), (100, 112, 91, 92), 100, entry_day, book, 5) == ((92, 'stop_first'), False)
    assert observed_exit(plan(), (92, 111, 90, 94), 100, later, book, 4) == ((92, 'stop_first'), False)
    assert observed_exit(plan(), (99, 105, 96, 103), 100, last, book, 4) == ((103, 'timeout'), False)


def test_panel_exposes_only_usable_bar_capture_instants_without_changing_output(tmp_path, monkeypatch):
    from datetime import date, datetime
    from types import SimpleNamespace

    from app.analytics.wait_payoff_replay import load_panel
    from app.market.clock import KST

    day = date(2026, 11, 9)
    monkeypatch.setattr('app.orders.entry_expectancy_observations.settings.agent_generation_start_date', day)
    snapshot = SimpleNamespace(
        id=999,
        agent_name='short-term-decider',
        symbol='005930',
        market_date=day,
        next_day_open_action='wait',
        decision_action='wait',
        entry_price_basis='trigger_limit',
        created_at=datetime(2026, 11, 9, 20, tzinfo=KST),
        feedback_received_at=None,
        target_price=110,
        stop_loss_price=95,
        suggested_holding_period='3 trading days',
        request_payload={'symbol_day_context': {'market': 'KOSPI'}},
        response_payload={
            'tactical_action': 'watch_for_trigger',
            'trigger_price': 100,
            'chase_limit_price': 100,
            'confidence_score_10': 4.4,
        },
    )
    captured = datetime(2026, 11, 11, 6, tzinfo=KST)
    bars = [
        SimpleNamespace(
            symbol='005930',
            trade_date=date(2026, 11, day_no),
            open_price=100,
            high_price=111,
            low_price=99,
            close_price=110,
            volume=300,
            captured_at=stamp,
        )
        for day_no, stamp in [(10, captured), (11, captured), (12, datetime(2026, 11, 14, 19, tzinfo=KST))]
    ]
    monkeypatch.setattr(
        'app.analytics.wait_payoff_replay._load_inputs',
        lambda **_: {'snapshots': [snapshot], 'bars': bars},
    )
    cutoff = datetime(2026, 11, 13, 18, tzinfo=KST)
    capture_times: dict[tuple[str, str], datetime] = {}
    result = load_panel(cutoff, tmp_path, 6, capture_times=capture_times)
    assert result == load_panel(cutoff, tmp_path, 6)
    assert capture_times == {('005930', '2026-11-10'): captured}
