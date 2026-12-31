"""Controls for the independent, delayed event study."""
import pytest

from app.analytics.event_ablation import Verdict, compare


def test_one_cash_slot_and_horizon_have_identical_terms_across_arms():
    bars = {'000001': [(100, 100, 100, 100)] * 3 + [(100, 110, 100, 110)]}
    row = Verdict('000001', 0, True, False, True)
    metrics = compare([row], bars, 'short', start=1, end=4, capital=100_000)
    assert metrics['A'] == metrics['B'] == metrics['D']
    assert metrics['A']['buys'] == 1
    assert metrics['C']['buys'] == 0
    assert metrics['C']['net_pct'] is None
    assert 0.93 < metrics['A']['net_pct'] < 0.96
    assert metrics['A']['mdd_pct'] < 0


def test_unpaired_news_is_unavailable_and_unmatured_or_duplicate_case_is_invalid():
    bars = {'000001': [(100, 100, 100, 100)] * 4}
    row = Verdict('000001', 0, True, True, None)
    assert 'D' not in compare([row], bars, 'short', start=1, end=4, capital=100000)
    for group in ([row, row], [Verdict('000001', 1, True, True, None)],
                  [Verdict('000001', -1, True, True, None)], [Verdict('000001', 0, False, True, None)],
                  [row, Verdict('000002', 0, True, True, False)]):
        with pytest.raises(ValueError):
            compare(group, bars, 'short', start=1, end=4, capital=100000)


def test_opening_order_size_never_uses_the_filling_price_or_future_liquidity():
    row = Verdict('000001', 0, True, True, False)
    data = [(100, 100, 100, 100), (80, 100, 80, 100), (100, 100, 100, 100), (100, 100, 100, 100)]
    def run():
        return compare([row], {'000001': data}, 'short', start=1, end=4, capital=100000)['A']
    # 99 shares based on the previous mark. Sizing after the gap would buy 124.
    assert 1.9 < run()['net_pct'] < 2
    data[2] = (0, 0, 0, 0)
    assert run()['unpriced'] == 1
    assert run()['net_pct'] < -7


def test_failed_auction_does_not_create_an_extra_slot_at_the_same_open():
    rows = [Verdict(str(i).zfill(6), 0, True, True, None) for i in range(11)]
    prices = {r.symbol: [(100, 100, 100, 100)] * 4 for r in rows}
    count = compare(rows, prices, 'short', start=1, end=4, capital=100000)['A']['buys']
    prices['000000'][1] = (0, 0, 0, 0)
    result = compare(rows, prices, 'short', start=1, end=4, capital=100000)['A']
    assert result['buys'] == count - 1


def test_entry_budget_and_net_marks_include_fees_and_tax_in_both_horizons():
    row = Verdict('005930', 0, True, True, True)
    data = [(1000, 1000, 1000, 1000)] * 20 + [(1000, 1300, 1000, 1300)]
    before = compare([row], {'005930': data}, 'signal', start=1, end=21, capital=100000)
    after = compare([row], {'005930': data}, 'signal', start=1, end=21, capital=100000, extra_bps=20)
    assert before['D']['buys'] == before['A']['wins'] == 1
    assert 2.6 < before['D']['net_pct'] < 2.7
    assert after['D']['net_pct'] < before['D']['net_pct']
