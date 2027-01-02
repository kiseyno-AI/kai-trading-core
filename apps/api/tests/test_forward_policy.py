import json

import pytest

from app.krx_archive import dual_account
from app.krx_archive.forward_policy import plan

PRICES = (50_000, 25_000, 100_000)
CLOSES = [100] * 11
SIGNAL = {
    "broad": 0.4,
    "day1": 0.01,
    "guard": False,
    "emergency": False,
    "leveraged_fraction": 0.0,
    "state": {"shield": False, "relief": False},
}


def _invested():
    book = dual_account.accounts()
    book["plain"]["lots"][0] = [100_000, 18, 0, 0, 0.0]
    return book


def test_reassess_after_two_sessions_only_sell_the_confirmed_reduction():
    book = _invested()
    base, empty, _ = plan(book, 0, PRICES, SIGNAL, CLOSES, {}, wait=False, one=False)
    assert base["plain"][0]["shares"] == [13, 0, 3] and not empty
    orders, pending, audit = plan(book, 0, PRICES, SIGNAL, CLOSES, {}, wait=True, one=False)
    assert not orders["plain"] and pending
    pending, _ = json.loads(json.dumps([pending, audit]))
    tomorrow, pending, _ = plan(book, 1, PRICES, SIGNAL, CLOSES, pending, wait=True, one=False)
    assert [o["slot"] for o in tomorrow["plain"]] == [1]
    reduced = dict(SIGNAL, broad=0.6, day1=-0.01)
    after, pending, _ = plan(book, 2, PRICES, reduced, CLOSES, pending, wait=True, one=False)
    assert after["plain"][0] == {"slot": 0, "shares": [15, 0, 2], "when": "close", "fraction": 0.0}
    assert pending == {}
    assert book == _invested()


@pytest.mark.parametrize(
    "updates, closes",
    [
        ({"guard": True}, CLOSES),
        ({"emergency": True}, CLOSES),
        ({"state": {"shield": True, "relief": True}}, CLOSES),
        ({}, [100] * 10 + [99]),
        ({}, [100] * 9 + [98, 99]),
        ({}, [100] * 10),
    ],
)
def test_risk_reduction_is_never_delayed_and_overrides_an_existing_review(updates, closes):
    book = _invested()
    risk = dict(SIGNAL, **updates)
    first, empty, _ = plan(book, 0, PRICES, risk, closes, {}, wait=True, one=False)
    assert first == dual_account.plan(book, 0, PRICES, risk) and not empty
    _, pending, _ = plan(book, 0, PRICES, SIGNAL, CLOSES, {}, wait=True, one=False)
    next_orders, remaining, _ = plan(book, 1, PRICES, risk, closes, pending, wait=True, one=False)
    assert next_orders["plain"][0] == {"slot": 0, "shares": [13, 0, 3], "when": "open", "fraction": 0.0}
    assert not remaining


def test_inactive_review_is_cancelled_and_stale_sessions_cannot_replay_orders():
    book = _invested()
    _, pending, _ = plan(book, 0, PRICES, SIGNAL, CLOSES, {}, wait=True, one=False)
    with pytest.raises(ValueError):
        plan(book, 3, PRICES, SIGNAL, CLOSES, pending, wait=True, one=False)
    after, empty, _ = plan(book, 2, PRICES, dict(SIGNAL, broad=0.9), CLOSES, pending, wait=True, one=False)
    assert [order["slot"] for order in after["plain"]] == [2]
    assert not empty


def test_leverage_transitions_do_not_wait_for_a_second_session():
    book = dual_account.accounts()
    book["leveraged"]["lots"][0] = [100_000, 18, 0, 0, 0.0]
    _, pending, _ = plan(book, 0, PRICES, SIGNAL, CLOSES, {}, wait=True, one=False)
    active = dict(SIGNAL, leveraged_fraction=0.5)
    orders, empty, _ = plan(book, 1, PRICES, active, CLOSES, pending, wait=True, one=True)
    assert orders["leveraged"][0] == {"slot": 0, "shares": [13, 0, 3], "when": "open", "fraction": 0.0}
    assert not empty
    book["leveraged"]["lots"][0] = [100_000, 16, 4, 0, 0.5]
    orders, empty, _ = plan(book, 0, PRICES, SIGNAL, CLOSES, {}, wait=True, one=True)
    assert orders == dual_account.plan(book, 0, PRICES, SIGNAL)
    assert not empty


@pytest.mark.parametrize("wait", [True, False])
def test_rounding_only_uses_existing_budget_for_one_additional_regular_share(wait):
    book = dual_account.accounts()
    prices = (50_000, 35_000, 100_000)
    active = dict(SIGNAL, leveraged_fraction=0.5)
    base = dual_account.plan(book, 0, prices, active)
    orders, empty, audit = plan(book, 0, prices, active, CLOSES, {}, wait=wait, one=True)
    # 399,387 won available before rounding. 4 leveraged units plus 5 ordinary cost 390,000.
    assert base["leveraged"][0]["shares"] == [4, 4, 5]
    assert orders["leveraged"][0]["shares"] == [5, 4, 5]
    assert orders["plain"] == base["plain"]
    assert not empty and audit
    assert book == dual_account.accounts()


@pytest.mark.parametrize("broad, guard, fraction", [(0.75, False, 0.5), (0.4, False, 0), (0.4, True, 0.5)])
def test_no_extra_share_without_budget_or_during_a_guard(broad, guard, fraction):
    book = dual_account.accounts()
    prices = (50_000, 35_000, 100_000)
    sig = dict(SIGNAL, broad=broad, guard=guard, leveraged_fraction=fraction)
    orders, _, _ = plan(book, 0, prices, sig, CLOSES, {}, wait=False, one=True)
    assert orders == dual_account.plan(book, 0, prices, sig)


@pytest.mark.parametrize("first", [0, 4])
def test_concurrent_reviews_keep_research_priority_across_slot_wrap_and_json_sorting(first):
    book = dual_account.accounts()
    second, third = (first + 1) % 5, (first + 2) % 5
    for slot in (first, second):
        book["plain"]["lots"][slot] = [100_000, 18, 0, 0, 0.0]
    _, pending, _ = plan(book, first, PRICES, SIGNAL, CLOSES, {}, wait=True, one=False)
    _, pending, _ = plan(book, second, PRICES, SIGNAL, CLOSES, pending, wait=True, one=False)
    pending = json.loads(json.dumps(pending, sort_keys=True))
    orders, _, _ = plan(book, third, PRICES, dict(SIGNAL, guard=True), CLOSES, pending, wait=True, one=False)
    assert [o["slot"] for o in orders["plain"]] == [second, first, third]
