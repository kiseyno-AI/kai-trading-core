import json

import pytest

from app.krx_archive import dual_account

PRICES = (100_000, 50_000, 100_000)
SIGNAL = {"broad": 0.8, "guard": False, "day1": 0.1, "leveraged_fraction": 0.5, "emergency": False}


def test_three_quarters_applies_to_equity_only_and_rechecks_the_gap_on_fill():
    book = dual_account.accounts()
    orders = dual_account.plan(book, 0, PRICES, dict(SIGNAL, leveraged_fraction=0.75))
    assert orders["plain"][0]["shares"] == [7, 0, 1]
    assert orders["leveraged"][0]["shares"] == [2, 10, 1]
    dual_account.settle(book, json.loads(json.dumps(orders)), (70_000, 90_000, 100_000), PRICES)
    # The two plain units support up to 420k in leveraged units at the open.
    assert book["leveraged"]["lots"][0][1:] == [2, 4, 1, 0.75]
    assert book["plain"]["lots"][0][1:] == [7, 0, 1, 0.0]
    assert book["leveraged"]["lots"][1:] == dual_account.accounts()["leveraged"]["lots"][1:]


def test_new_lot_respects_drift_across_old_lots_without_rewriting_them():
    book = dual_account.accounts()
    old = [300_000, 1, 12, 0, 0.5]
    book["leveraged"]["lots"][2] = old.copy()
    orders = dual_account.plan(book, 0, PRICES, dict(SIGNAL, leveraged_fraction=0.75))
    assert orders["leveraged"][0]["shares"] == [3, 8, 1]
    dual_account.settle(book, orders, (100_000, 70_000, 100_000), PRICES)
    assert book["leveraged"]["lots"][0][1:] == [3, 5, 1, 0.75]
    assert book["leveraged"]["lots"][2] == old


def test_three_quarters_exits_all_lots_then_reenters_only_the_due_lot():
    book = dual_account.accounts()
    active = dict(SIGNAL, leveraged_fraction=0.75)
    for slot in range(5):
        dual_account.settle(book, dual_account.plan(book, slot, PRICES, active), PRICES, PRICES)
    assert all(lot[2] == 10 for lot in book["leveraged"]["lots"])
    blocked = dict(active, leveraged_fraction=0.0, emergency=True)
    orders = dual_account.plan(book, 0, PRICES, blocked)
    assert [o["when"] for o in orders["leveraged"]] == ["open"] * 5
    dual_account.settle(book, orders, PRICES, PRICES)
    assert all(lot[2] == 0 for lot in book["leveraged"]["lots"])
    dual_account.settle(book, dual_account.plan(book, 1, PRICES, active), PRICES, PRICES)
    assert [i for i, lot in enumerate(book["leveraged"]["lots"]) if lot[2]] == [1]


def test_half_capital_in_each_book_and_leverage_only_in_equity():
    book = dual_account.accounts()
    before = json.dumps(book)
    plans = dual_account.plan(book, 0, PRICES, SIGNAL)
    assert before == json.dumps(book)
    assert plans["plain"] == [{"slot": 0, "when": "open", "shares": [7, 0, 1], "fraction": 0.0}]
    assert plans["leveraged"] == [{"slot": 0, "when": "open", "shares": [4, 6, 1], "fraction": 0.5}]
    marks = dual_account.settle(book, json.loads(json.dumps(plans)), PRICES, (110_000, 60_000, 100_000))
    fee = 1.0015 * 1.00003505814 - 1
    assert marks["plain"]["nav"] == pytest.approx(5_070_000 - 800_000 * fee)
    assert marks["leveraged"]["nav"] == pytest.approx(5_100_000 - 800_000 * fee)
    assert marks["combined"]["nav"] == pytest.approx(10_170_000 - 1_600_000 * fee)
    assert marks["combined"]["cost"] == pytest.approx(1_600_000 * fee)
    assert marks["plain"]["leveraged_pct"] == 0
    assert marks["combined"]["leveraged_pct"] == pytest.approx(360_000 / marks["combined"]["nav"] * 100)
    assert marks["combined"]["mdd_pct"] == 0
    for account in book.values():
        assert account["lots"][1:] == [[1_000_000, 0, 0, 0, 0.0]] * 4


def test_emergency_converts_all_sleeves_at_open_and_keeps_original_close_plan():
    book = dual_account.accounts()
    for slot in range(5):
        orders = dual_account.plan(book, slot, PRICES, SIGNAL)
        dual_account.settle(book, orders, PRICES, PRICES)
    signal = dict(SIGNAL, emergency=True, leveraged_fraction=0.0, guard=True, broad=0.0)
    plans = dual_account.plan(book, 2, PRICES, signal)
    assert [o["slot"] for o in plans["leveraged"] if o["when"] == "open"] == list(range(5))
    assert plans["leveraged"][-1] == {"slot": 2, "when": "close", "shares": [0, 0, 9], "fraction": 0.0}
    assert len(plans["plain"]) == 1
    mark = dual_account.settle(book, plans, PRICES, (110_000, 10_000, 100_000))
    # Five lots each sell six 50k ETF units then buy three 100k plain units.
    # The due sleeve sells its seven plain units at 110k and buys eight extra bonds at 100k.
    gross_sold = 5 * 300_000 + 770_000
    gross_bought = 5 * 300_000 + 800_000
    assert mark["leveraged"]["cost"] == pytest.approx(
        gross_sold * (1 - 0.9985 * 0.99996654028) + gross_bought * (1.0015 * 1.00003505814 - 1)
    )
    assert mark["leveraged"]["leveraged_pct"] == 0
    assert all(lot[2] == lot[4] == 0 for lot in book["leveraged"]["lots"])
    assert book["leveraged"]["lots"][2][1:4] == [0, 0, 9]
    assert book["leveraged"]["lots"][3][1:4] == [7, 0, 1]


def test_no_borrowing_even_after_large_gaps_and_marks_only_never_trade():
    book = dual_account.accounts()
    close = (125_000, 90_000, 100_000)
    decision = dual_account.plan(book, 0, PRICES, dict(SIGNAL, broad=1.0, day1=-0.1))
    assert decision["leveraged"][0]["when"] == "close"
    dual_account.settle(book, decision, PRICES, close)
    assert book["plain"]["lots"][0][1:4] == [7, 0, 0]
    assert book["leveraged"]["lots"][0][1:4] == [5, 4, 0]
    assert book["leveraged"]["lots"][0][0] > 0
    marks = dual_account.settle(book, None, PRICES, PRICES)
    assert marks["combined"]["cost"] == 0
    assert marks["combined"]["mdd_pct"] < -4
    assert marks["combined"]["return_pct"] == marks["combined"]["mdd_pct"]
    assert dual_account.plan(book, 0, PRICES, dict(SIGNAL, broad=0.94))["leveraged"] == []


@pytest.mark.parametrize(
    "patch",
    [
        {"leveraged_fraction": 0.501}, {"leveraged_fraction": 0.751}, {"leveraged_fraction": float("nan")},
        {"emergency": True}, {"emergency": True, "leveraged_fraction": 0.75},
        {"day1": float("inf")}, {"broad": -0.01}, {"guard": 1}, {"emergency": 0},
    ],
)
def test_reject_inconsistent_or_invalid_signals(patch):
    with pytest.raises(ValueError):
        dual_account.plan(dual_account.accounts(), 0, PRICES, {**SIGNAL, **patch})


@pytest.mark.parametrize(
    ("key", "bad"),
    [
        ("shares", [0, 0, 1.5]), ("shares", [0, 0, -1]), ("shares", [0, True, 1]),
        ("slot", -1), ("slot", True), ("fraction", 0.7), ("when", "later"),
    ],
)
def test_invalid_second_order_cannot_partially_settle_first_account(key, bad):
    book = dual_account.accounts()
    decision = dual_account.plan(book, 0, PRICES, SIGNAL)
    decision["leveraged"][0][key] = bad
    with pytest.raises(ValueError):
        dual_account.settle(book, decision, PRICES, PRICES)
    assert book == dual_account.accounts()


def test_invalid_price_or_leveraged_plain_book_is_rejected():
    book = dual_account.accounts()
    with pytest.raises(ValueError):
        dual_account.plan(book, 0, (0, 1, 1), SIGNAL)
    with pytest.raises(ValueError):
        dual_account.settle(book, None, PRICES, (1, float("nan"), 1))
    decision = dual_account.plan(book, 0, PRICES, SIGNAL)
    decision["plain"][0]["shares"][1] = 1
    with pytest.raises(ValueError):
        dual_account.settle(book, decision, PRICES, PRICES)
    book["plain"]["lots"][0][2] = 1
    with pytest.raises(ValueError):
        dual_account.plan(book, 0, PRICES, SIGNAL)


def test_duplicate_or_corrupt_ledger_is_not_replayed():
    book = dual_account.accounts()
    plans = dual_account.plan(book, 0, PRICES, SIGNAL)
    plans["leveraged"] *= 2
    with pytest.raises(ValueError):
        dual_account.settle(book, plans, PRICES, PRICES)
    assert book == dual_account.accounts()
    book["plain"]["mdd_pct"] = 4
    with pytest.raises(ValueError):
        dual_account.plan(book, 0, PRICES, SIGNAL)


def test_open_emergency_replaces_scheduled_trade_instead_of_adding_cost():
    book = dual_account.accounts()
    plans = dual_account.plan(book, 0, PRICES, SIGNAL)
    dual_account.settle(book, plans, PRICES, PRICES)
    # Within the ordinary allocation band, but the leveraged ETF fraction changed.
    signal = dict(SIGNAL, broad=0.70, emergency=True, leveraged_fraction=0)
    orders = dual_account.plan(book, 0, PRICES, signal)
    assert orders["leveraged"] == [{"slot": 0, "when": "open", "shares": [7, 0, 1], "fraction": 0.0}]
    dual_account.settle(book, orders, PRICES, PRICES)
    assert book["leveraged"]["lots"][0][1:] == [7, 0, 1, 0.0]


def test_legacy_pairs_still_reject_price_triples():
    from app.krx_archive import guard_account

    old = guard_account.accounts()
    with pytest.raises(ValueError):
        guard_account.settle(old, 0, None, PRICES, PRICES)
    assert old == guard_account.accounts()


def test_purchase_is_capped_again_at_the_executable_price_without_upward_resizing():
    book = dual_account.accounts()
    plans = dual_account.plan(book, 0, PRICES, SIGNAL)
    gap = (70_000, 90_000, 100_000)
    dual_account.settle(book, plans, gap, PRICES)
    # The stock side falls to 280k, permitting only three 90k double ETF units.
    assert book["leveraged"]["lots"][0][1:4] == [4, 3, 1]
    assert plans["leveraged"][0]["shares"] == [4, 6, 1]


def test_existing_drift_limits_next_lot_without_forcing_sales():
    book = dual_account.accounts()
    book["leveraged"]["lots"][2] = [200_000, 2, 12, 0, 0.5]
    frozen = dual_account.plan(book, 0, PRICES, SIGNAL)
    # To offset a 400k deficit, only 100k of new leverage fits alongside 600k of new stock.
    assert frozen["leveraged"][0]["shares"] == [6, 2, 1]
    dual_account.settle(book, frozen, (100_000, 70_000, 100_000), PRICES)
    assert book["leveraged"]["lots"][0][1:4] == [6, 0, 1]
    assert book["leveraged"]["lots"][2] == [200_000, 2, 12, 0, 0.5]


def test_unfilled_stock_cannot_fund_new_leverage_and_cheaper_gaps_cannot_increase_orders():
    book = dual_account.accounts()
    frozen = dual_account.plan(book, 0, PRICES, SIGNAL)
    dual_account.settle(book, frozen, (1_500_000, 5_000, 100_000), PRICES)
    assert book["leveraged"]["lots"][0][1:4] == [0, 0, 1]
    second = dual_account.plan(book, 1, PRICES, SIGNAL)
    dual_account.settle(book, second, (90_000, 10_000, 100_000), PRICES)
    assert book["leveraged"]["lots"][1][1:4] == [4, 6, 1]


def test_planned_sale_cannot_raise_leverage_above_half_by_rounding():
    book = dual_account.accounts()
    orders = dual_account.plan(book, 0, PRICES, dict(SIGNAL, broad=1.0))
    dual_account.settle(book, orders, PRICES, PRICES)
    assert book["leveraged"]["lots"][0][1:4] == [5, 8, 0]
    # Seven 50k units alongside three 100k shares would overweight leverage,
    # even though the sleeve sells both funds and neither price changes.
    orders = dual_account.plan(book, 0, PRICES, dict(SIGNAL, broad=0.55))
    assert orders["leveraged"][0]["shares"] == [4, 6, 2]
    dual_account.settle(book, orders, PRICES, PRICES)
    assert book["leveraged"]["lots"][0][1:4] == [4, 6, 2]


def test_drift_cannot_force_a_trade_in_a_held_sleeve():
    book = dual_account.accounts()
    book["leveraged"]["lots"][0] = [150_000, 3, 7, 2, 0.5]
    book["leveraged"]["lots"][1] = [200_000, 2, 12, 0, 0.5]
    orders = dual_account.plan(book, 0, PRICES, dict(SIGNAL, broad=0.65))
    assert orders["leveraged"] == []
    dual_account.settle(book, orders, PRICES, PRICES)
    assert book["leveraged"]["lots"][0][1:4] == [3, 7, 2]
