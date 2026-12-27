from datetime import UTC, datetime, timedelta

from app.analytics.wait_payoff_replay import QuoteEntry, portfolio
from app.orders.wait_pricing import pricing_plan

DAY = '2026-12-21'


def row(**changes):
    return {
        'symbol': '005930',
        'source_snapshot_id': 7,
        'entry_session': DAY,
        'decision_agent_name': 'signal-decider',
        'buy_direction': 'at_or_below',
        'trigger_price': 6210,
        'chase_limit_price': 6300,
        'target_price': 6880,
        'stop_loss_price': 5740,
        'horizon_end_at': '2026-12-28T15:30:00+09:00',
    } | changes


def test_core_reserves_at_computed_cap_and_exits_at_the_original_stop():
    decision = row()
    bars = {('005930', DAY): (5900, 5950, 5530, 5610)}
    plan = pricing_plan(decision, 690)
    fill = {7: QuoteEntry(5900, 500, (5730, 'stop_first'), 500, 500)}
    result = portfolio([decision], [DAY], bars, asks=fill, pricing={7: plan})
    assert result['stop_first'] == 1
    assert result['open'] == 0
    assert -0.34 < result['return_pct'] < -0.32
    blocked = pricing_plan(row(target_price=6310), 1600)
    assert portfolio([decision], [DAY], bars, asks=fill, pricing={7: blocked})['entries'] == 0


def test_a_second_better_ask_can_pass_but_an_invalidated_setup_stays_out():
    from app.analytics.wait_pricing_replay import paired_entries
    from app.analytics.wait_quote_tape import Book

    now = datetime(2026, 12, 21, 0, 15, tzinfo=UTC)
    decision = row()
    plan = pricing_plan(decision, 690)

    def event(seconds, bid, ask, size=50):
        stamp = now + timedelta(seconds=seconds)
        return Book('005930', stamp, stamp, bid, ask, size, size)

    path = [event(0, 5950, 6100), event(2, 5950, 5960), event(3, 6880, 6890, 5), event(4, 5700, 5710)]
    result = paired_entries([decision], {7: plan}, path)
    assert result[7].price == 5960
    assert result[7].quantity == 50
    assert result[7].exit_for(5) == (6880, 'target_first')
    assert result[7].exit_for(6) == (5700, 'stop_first')
    path.insert(1, event(1, 5740, 5750))
    assert not paired_entries([decision], {7: plan}, path)


def test_first_ask_replay_and_paired_replay_use_identical_budget_and_stop():
    from app.analytics.wait_pricing_replay import compare
    from app.analytics.wait_quote_tape import Book

    decision = row()
    now = datetime(2026, 12, 21, 0, 15, tzinfo=UTC)
    path = {
        DAY: [
            Book('005930', now, now, 5950, 6100, 90, 100),
            Book('005930', now + timedelta(seconds=5), now + timedelta(seconds=5), 5950, 5960, 50, 100),
        ]
    }
    bar = {('005930', DAY): (6120, 6200, 5750, 5880)}
    asks = {7: QuoteEntry(6100, 100)}
    records = {7: {'entry': {'price_received_at': now.isoformat()}, 'events': []}}
    result = compare([decision], [DAY], bar, {7: 690}, asks, records, path, recent=DAY)
    assert result['core']['one_tick']['entries'] == 0
    assert result['core']['paired']['entries'] == 1
    assert result['core']['paired_first']['entries'] == 0
    assert result['core']['paired']['return_pct'] < 0
    assert result['core']['paired']['open'] == 1
    assert result['current']['one_tick']['entries'] == 1
    assert result['atr_size_only']['one_tick']['entries'] == 1


def test_a_delayed_preceding_stop_does_not_override_a_later_market_snapshot():
    from app.analytics.wait_pricing_replay import paired_entries
    from app.analytics.wait_quote_tape import Book

    stamp = datetime(2026, 12, 21, 0, 15, tzinfo=UTC)
    quotes = [
        Book('005930', stamp, stamp, 5950, 6100, 10, 10),
        Book('005930', stamp - timedelta(seconds=1), stamp, 5740, 5750, 10, 10),
        Book('005930', stamp + timedelta(seconds=1), stamp + timedelta(seconds=1), 5950, 5960, 10, 10),
    ]
    assert paired_entries([row()], {7: pricing_plan(row(), 690)}, quotes)[7].price == 5960


def test_both_rules_skip_the_same_synthetic_bid_at_invalidation():
    from app.analytics.wait_pricing_replay import compare

    bars = {('005930', DAY): (6110, 6210, 5730, 5850)}
    records = {7: {'entry': {'price_received_at': DAY + 'T09:03:00+09:00'}, 'events': []}}
    result = compare([row()], [DAY], bars, {7: 690}, {7: QuoteEntry(5750, 10)}, records, {}, recent=DAY)
    assert result['current']['one_tick']['entries'] == result['core']['one_tick']['entries'] == 0
