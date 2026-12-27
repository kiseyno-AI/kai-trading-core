import pytest

from app.orders.wait_pricing import pricing_plan


def signal(**changes):
    return {
        'decision_agent_name': 'signal-decider',
        'buy_direction': 'at_or_below',
        'trigger_price': '6210',
        'chase_limit_price': '6300',
        'target_price': '6880',
        'stop_loss_price': '5740',
    } | changes


def test_reprices_when_the_book_changes_without_moving_the_thesis_stop():
    row = signal()
    plan = pricing_plan(row, 690)
    assert plan.stop == 5740 and plan.risk_stop == 5520
    assert plan.cap == 5970
    assert not plan.quote(ask=6210, bid=6200, depth=100).eligible
    quote = plan.quote(ask=5770, bid=5760, depth=50)
    assert quote.limit == 5960 and quote.eligible
    assert float(quote.ratio) == pytest.approx(3.708, abs=0.001)
    assert not plan.quote(ask=5740, bid=5730, depth=100).eligible
    assert row['stop_loss_price'] == '5740'


def test_short_cap_crosses_a_tick_band_and_reserves_fees_and_volatility_risk():
    row = signal(
        decision_agent_name='short-term-decider',
        buy_direction='at_or_above',
        trigger_price=19990,
        chase_limit_price=20200,
        stop_loss_price=19700,
        target_price=22500,
    )
    plan = pricing_plan(row, 2000)
    assert plan.cap == 19990
    assert plan.quote(bid=19980, ask=19990, depth=3).eligible
    assert not plan.quote(bid=19990, ask=20000, depth=3).eligible
    assert pricing_plan(row, 2000, chase_ticks=1).cap == 20000
    assert pricing_plan(row, 2000, chase_ticks=2).cap == 20050
    assert plan.quantity(cash=100000, risk=3300) == 3
    assert plan.quantity(cash=19990, risk=100000) == 0
    assert plan.quantity(cash=100000, risk=1000) == 0
    assert pricing_plan(row | {'target_price': 20400}, 2000).cap == 0


def test_wide_spread_never_carries_forward_a_previous_clearance():
    plan = pricing_plan(signal(), 690)
    assert plan.quote(ask=5960, bid=5950, depth=1).eligible
    assert not plan.quote(ask=5960, bid=5860, depth=10).eligible
    for bad in (None, 0, 'NaN', 'Infinity', True):
        with pytest.raises(ValueError):
            pricing_plan(signal(), bad)
    for bid, ask, size in [(5700, 5751, 1), (5860, 5860, 1), (5850, 5860, 0), (5860, 5850, 1)]:
        with pytest.raises(ValueError):
            plan.quote(bid=bid, ask=ask, depth=size)
