import pytest


def test_independent_plans_pay_costs_once_and_use_only_prior_prices():
    from app.krx_archive.guard_account import accounts, plan, settle

    book = accounts()
    decision = plan(book, 0, (100_000, 100_000), {"broad": 0.8, "guard": True, "day1": 0.1})
    assert decision["baseline"] == {"weight": 0.8, "when": "open", "shares": [15, 3]}
    assert decision["guarded"] == {"weight": 0.4, "when": "open", "shares": [7, 11]}
    nav = settle(book, 0, decision, (100_000, 100_000), (110_000, 100_000))
    cost = 1_800_000 * (1.0015 * 1.00003505814 - 1)
    for key, gain in [("baseline", 150_000), ("guarded", 70_000)]:
        assert nav[key]["nav"] == pytest.approx(10_000_000 + gain - cost)
        assert nav[key]["cost"] == pytest.approx(cost)
        assert nav[key]["mdd_pct"] == 0
        assert book[key]["lots"][1:] == [[2_000_000, 0, 0]] * 4


def test_no_late_trade_and_no_borrowing_after_gap():
    from app.krx_archive.guard_account import accounts, plan, settle

    book = accounts()
    px = (100_000, 100_000)
    signal = {"broad": 1.0, "guard": False, "day1": -0.1}
    orders = plan(book, 0, px, signal)
    assert orders["baseline"]["when"] == "close"
    close = (125_000, 100_000)
    settle(book, 0, orders, px, close)
    cash, count, bonds = book["guarded"]["lots"][0]
    assert count == 15 and cash >= 0 and bonds == 0
    assert plan(book, 0, close, {**signal, "broad": 0.96})["guarded"]["when"] == "hold"
    mark = settle(book, 0, None, close, px)
    assert mark["guarded"]["cost"] == 0
    assert book["guarded"]["lots"][0] == [cash, 15, 0]
    assert mark["guarded"]["mdd_pct"] < -3
    sale = plan(book, 0, px, {**signal, "broad": 0.0})
    mark = settle(book, 0, sale, px, px)
    assert book["guarded"]["lots"][0][1:] == [0, 16]
    assert mark["guarded"]["cost"] == pytest.approx(
        1_500_000 * (1 - 0.9985 * 0.99796654028) + 1_600_000 * (1.0015 * 1.00003505814 - 1)
    )


@pytest.mark.parametrize(
    ("stocks", "target", "risk", "expected"),
    [(8, 0.6, False, 0.55), (12, 0.4, False, 0.45), (12, 0.8, True, 0.4), (4, 0.8, True, 0.35)],
)
def test_asymmetric_sleeve_stops_at_band_except_for_risk_sales(stocks, target, risk, expected):
    from app.krx_archive.guard_account import accounts, plan, settle

    book = accounts()
    px = (100_000, 100_000)
    signal = {"broad": target, "guard": risk, "day1": 0.1}
    initial = plan(book, 0, px, signal)
    assert initial["asymmetric"] == initial["guarded"]
    for account in book.values():
        account["lots"][0] = [0, stocks, 20 - stocks]
    legacy = {k: v for k, v in book.items() if k != "asymmetric"}
    previous = plan(legacy, 0, px, signal)
    orders = plan(book, 0, px, signal)
    assert orders["asymmetric"]["weight"] == pytest.approx(expected)
    assert orders["asymmetric"]["when"] == previous["guarded"]["when"]
    assert all(orders[k] == previous[k] for k in legacy)
    mark = settle(book, 0, orders, px, px)
    assert mark["asymmetric"]["cost"] > 0
    assert book["asymmetric"]["lots"][0][1] == round(expected * 20) - 1
    assert book["asymmetric"]["lots"][0][0] >= 0


def test_asymmetric_sleeve_inside_band_keeps_shares_even_during_guard():
    from app.krx_archive.guard_account import accounts, plan

    book = accounts()
    book["asymmetric"]["lots"][0] = [0, 8, 12]
    orders = plan(book, 0, (100_000, 100_000), {"broad": 0.74, "guard": True, "day1": 0})
    assert orders["asymmetric"] == {"weight": 0.37, "when": "hold", "shares": [8, 12]}
    assert book["baseline"]["lots"][0] == [2_000_000, 0, 0]
