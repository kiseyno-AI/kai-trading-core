"""Causal controls for the research-only disclosure replay."""

from app.analytics.contract_replay import Contract, opportunities


def test_one_reaction_day_then_entry_at_next_open_without_future_extremes():
    days = [str(i).zfill(4) for i in range(486)]
    prices = [(10000, 10600, 9900, 10200)] * len(days)
    prices[481] = (10100, 19000, 100, 15000)
    signal, = opportunities([Contract('0479', '005930', 21, 365)], {'005930': prices}, days)
    assert (signal.day, signal.entry) == (481, 10100)
    prices[481:] = [(10100, 10200, 9900, 10000)] * 5
    assert list(opportunities([Contract('0479', '005930', 21, 365)], {'005930': prices}, days)) == [signal]


def test_multiple_same_issuer_notices_before_an_open_are_not_separate_bets():
    notices = [Contract('0479', '005930', 20, 730), Contract('0479', '005930', 11, None)]
    assert not list(opportunities(notices, {}, [str(i).zfill(4) for i in range(486)]))


def test_missing_or_discontinuous_prices_after_purchase_cannot_erase_a_loss():
    from app.analytics.contract_replay import Opportunity, Plan, simulate

    row = Opportunity(0, '005930', 10000, (), Plan(9700, 11000, 100, 4), None)
    prices = {'005930': [(10000, 10100, 9900, 10000), (0, 0, 0, 0), (2000, 2100, 1900, 2000)]}
    result = simulate([row], prices, 0, 3, 'short', 'current', 1000000)
    assert result['buys'] == result['unpriced'] == 1
    assert result['net_pct'] == -29.29


def test_missing_market_session_cannot_be_silently_skipped(tmp_path):
    import sqlite3

    import pytest

    from app.analytics.contract_replay import load_inputs

    events = tmp_path / 'events.sqlite3'
    quotes = tmp_path / 'quotes.sqlite3'
    with sqlite3.connect(events) as db:
        db.executescript("""
            CREATE TABLE orders_disclosed (date, symbol, sales_pct, period_days, source, id);
            INSERT INTO orders_disclosed VALUES ('2025-01-02', '005930', 5, 300, 'DART', '20250102123456');
            CREATE TABLE market (date);
            INSERT INTO market VALUES ('2025-01-02'), ('2025-01-03');
        """)
    with sqlite3.connect(quotes) as db:
        db.executescript("""
            CREATE TABLE prices (day, symbol, open, high, low, close, volume, usable, series);
            INSERT INTO prices VALUES ('2025-01-02','005930',101,102,99,100,1000,1,'stock');
        """)
    with pytest.raises(ValueError, match='calendar'):
        load_inputs(events, quotes)


def test_no_daily_entry_above_reaction_anchor_even_if_reward_is_large():
    prices = [(10000, 12500, 9900, 10200)] * 486
    prices[481] = (10300, 10400, 9900, 10100)
    row, = opportunities([Contract('0479', '005930', 20, 500)], {'005930': prices}, [str(i).zfill(4) for i in range(486)])
    assert row.signal is None and row.short is None


def test_ex_rights_adjusts_barriers_without_spending_nontradable_shares():
    from app.analytics.contract_replay import Opportunity, Plan, simulate

    entry = Opportunity(0, '000001', 30000, (), Plan(29400, 32100, 200, 4), None)
    series = [
        (30000, 31000, 30000, 30000), (11000, 11200, 10900, 11000),
        (11000, 11300, 10900, 11100), (10000, 10200, 9900, 10000),
    ]
    # Nine old shares exit on a 32,100 adjusted target. The extra 18 are locked until day 3.
    res = simulate([entry], {'000001': series}, 0, 4, 'short', 'current', 1000000,
                   bonuses={(1, '000001'): (3, 10000, 3)})
    assert res['unpriced'] == 0 and res['target'] == 1
    assert res['net_pct'] == 0.45


def test_fixed_screen_exit_stress_charges_proceeds_without_reselecting():
    from app.analytics.contract_replay import Opportunity, Plan, simulate

    row = Opportunity(0, '005930', 10000, (), Plan(9700, 11000, 100, 4), None)
    prices = {'005930': [(10000, 10100, 9900, 10000)] * 3}
    result = simulate([row], prices, 0, 3, 'short', 'current', 1000000, exit_stress_bps=50)
    assert result['buys'] == result['expiry'] == 1
    assert result['net_pct'] == -0.435
    assert simulate([], prices, 0, 3, 'short', 'current', 1000000)['net_pct'] is None


def test_reaction_close_must_recover_the_upper_half_below_the_open():
    days = [str(i).zfill(4) for i in range(486)]
    series = [(10000, 10600, 9900, 10200)] * len(days)
    event = Contract(days[479], '005930', 12, 730)
    series[480] = (10200, 10400, 9600, 10000)
    row, = opportunities([event], {'005930': series}, days)
    assert row.flags == ('recovered',)
    series[480] = (10200, 10400, 9600, 9990)
    row, = opportunities([event], {'005930': series}, days)
    assert row.flags == ()


def test_short_target_day_one_changes_calibration_only_and_never_overrules_a_stop():
    from app.analytics.contract_replay import _calibrate

    base = {'open_price': 10000, 'high_price': 10100, 'low_price': 9900, 'close_price': 10000}
    bars = [dict(base, high_price=11500), base, base] * 80
    assert _calibrate(bars, 3, 9700, 11000, 10000, 100, False) == -100
    assert _calibrate(bars, 3, 9700, 11000, 10000, 100, True) == 900
    bars[0::3] = [dict(base, high_price=11500, low_price=9500)] * 80
    assert _calibrate(bars, 3, 9700, 11000, 10000, 100, True) == -400


def test_auction_sizing_does_not_know_the_open_or_reuse_a_missed_reservation():
    from app.analytics.contract_replay import Opportunity, Plan, simulate

    plan = Plan(9600, 12000, 100, 50)
    rows = [Opportunity(0, code, 10000, (), plan, None) for code in ('000001', '000002')]
    series = [(9900, 10100, 9800, 10000)] * 3
    # 30 units exhaust risk before the auction. Do not replace an unfilled order.
    prices = {'000001': [(10100, 10100, 9900, 10000)] + series[1:], '000002': series}
    result = simulate(rows, prices, 0, 3, 'short', 'current', 1010000, auction=True)
    assert result['buys'] == 0 and result['unfilled'] == 1
    # An opening gap below the stop is a purchase followed by a stop at the open.
    prices['000001'] = [(9400, 10100, 9300, 10000)] + series[1:]
    result = simulate(rows, prices, 0, 3, 'short', 'current', 1010000, auction=True)
    assert result['stop'] == result['buys'] == 1
    assert result['net_pct'] == -0.297


def test_auction_proposal_is_identical_before_a_gap_up_down_or_missing_print():
    days = [str(i).zfill(4) for i in range(486)]
    series = [(10000, 12500, 9900, 10200)] * len(days)
    proposals = []
    for price in (0, 10000, 10800):
        series[481] = (price, 0, 0, 0)
        proposal, = opportunities([Contract('0479', '005930', 18, 365)], {'005930': series}, days, auction=True)
        proposals.append(proposal)
    assert len(set(proposals)) == 1 and proposals[0].entry == 10200
