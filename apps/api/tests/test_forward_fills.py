from copy import deepcopy
from datetime import datetime, timedelta

import pytest

from app.krx_archive import dual_account
from app.krx_archive.forward_fills import SYMBOLS, match


def snapshots():
    start = datetime.fromisoformat("2027-01-04T10:00:04+09:00")
    rows = []
    for i in range(5):
        stamp = (start + timedelta(seconds=i * 6)).isoformat()
        rows.append(
            {
                s: {
                    "bid": 99995,
                    "ask": 100000,
                    "bid_size": 50,
                    "ask_size": 50,
                    "observed": stamp,
                    "received": stamp,
                }
                for s in SYMBOLS
            }
        )
    return rows


def order(shares, fraction=0):
    return {"slot": 0, "when": "open", "shares": shares, "fraction": fraction}


def test_competing_lots_do_not_reuse_depth_and_unfilled_plain_cannot_support_leverage():
    tape = snapshots()
    tape[3][SYMBOLS[0]]["ask_size"] = 3
    orders = {"plain": [order([2, 0, 0])], "leveraged": [order([2, 1, 0], 0.5)]}
    book = dual_account.accounts()
    result = match(book, orders, "open", tape)
    assert result["missing"] is False
    assert result["unfilled"] == 1 and result["blocked"] == 1
    assert book["plain"]["lots"][0][1:4] == [2, 0, 0]
    assert book["leveraged"]["lots"][0][1:4] == [1, 0, 0]
    assert book["plain"]["lots"][0][0] == pytest.approx(1e6 - 200000 * 1.00003505814)
    assert result["fees"] == pytest.approx(300000 * 0.00003505814)


def test_unobserved_is_not_a_failed_limit_or_a_zero_size():
    for change, missing in [({"ask": 100005}, False), ({"ask_size": 0}, False), ({"error": "late"}, True)]:
        tape = snapshots()
        if "error" in change:
            tape[3][SYMBOLS[0]] = change
        else:
            tape[3][SYMBOLS[0]].update(change)
        book = dual_account.accounts()
        result = match(book, {"plain": [order([2, 0, 0])], "leveraged": []}, "open", tape)
        assert result["missing"] == missing
        assert result["unfilled"] == (0 if missing else 2)
        assert book == dual_account.accounts()


def test_incomplete_sale_never_spends_the_expected_proceeds():
    tape = snapshots()
    tape[2][SYMBOLS[0]]["bid_size"] = 1
    book = dual_account.accounts()
    lot = book["plain"]["lots"][0]
    lot[:4] = [0, 10, 0, 0]
    result = match(book, {"plain": [order([0, 0, 9])], "leveraged": []}, "open", tape)
    assert lot[1:4] == [9, 0, 0]
    assert lot[0] == pytest.approx(99995 * 0.99996654028)
    assert result["unfilled"] == 9 and result["blocked"] == 9


def test_duplicate_or_old_snapshot_is_not_a_fill():
    tape = snapshots()
    tape[3] = deepcopy(tape[2])
    book = dual_account.accounts()
    result = match(book, {"plain": [order([2, 0, 0])], "leveraged": []}, "open", tape)
    assert result["missing"]
    assert book == dual_account.accounts()


def test_same_time_buys_cannot_spend_future_price_improvement_or_missed_fill():
    for price in (99990, 100000, 100005):
        tape = snapshots()
        tape[3][SYMBOLS[0]].update(bid=99980, ask=price)
        result = match(dual_account.accounts(), {"plain": [order([5, 0, 5])], "leveraged": []}, "open", tape)
        assert [leg["allowed"] for leg in result["legs"]] == [5, 4]


def test_protection_at_fill_does_not_rescale_earlier_intent():
    tape = snapshots()
    tape[3][SYMBOLS[0]].update(bid=100000, ask=100005)
    book = dual_account.accounts()
    book["leveraged"]["lots"][0][1] = 1
    result = match(book, {"plain": [], "leveraged": [order([1, 1, 0], 0.5)]}, "open", tape)
    (leg,) = result["legs"]
    assert leg["allowed"] == 1 and leg["status"] == "support" and leg["filled"] == 0
