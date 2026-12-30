from datetime import datetime

import pytest

from app.krx_archive.access import KST
from app.krx_archive.dual_rebalance import deltas, deltas_half, freeze, freeze_half

DAY = "2027-01-04"
PRICES = {"069500": 100_000, "122630": 50_000, "114260": 100_000}


def stamp(t):
    return datetime.fromisoformat(f"{DAY}T{t}").replace(tzinfo=KST)


def preview(**signal):
    return {
        "session": DAY,
        "signal_day": "2026-12-30",
        "captured": "2026-12-30T19:30:00+09:00",
        "checked_at": stamp("08:05").isoformat(),
        "reference_closes_krw": PRICES.copy(),
        "signal": {
            "broad": 0.8,
            "guard": False,
            "day1": 0.1,
            "leveraged_fraction": 0.75,
            "emergency": False,
            **signal,
        },
    }


def lot(cash=1_000_000, holdings=None):
    return {"cash": cash, "reserved": 0, "available": cash, "holdings": holdings or {}, "reserved_sales": {}}


def inventory():
    return {name: [lot() for _ in range(5)] for name in ("plain", "leveraged")}


def test_rotate_from_actual_funding_and_size_each_strategy_from_its_own_inventory():
    funds = inventory()
    funds["plain"][1] = lot(500_000, {"069500": 2})
    result = freeze(preview(), funds, first_session="2026-12-30", now=stamp("09:30"))
    assert result["executable"] is False
    assert result["slot"] == 1
    assert result["targets"]["plain"][0]["shares"] == [5, 0, 1]
    assert result["targets"]["leveraged"][0]["shares"] == [2, 10, 1]


@pytest.mark.parametrize(
    "key, value",
    [
        ("session", "2027-01-05"),
        ("signal_day", "2026-12-29"),
        ("captured", "2027-01-04T08:00:00+09:00"),
        ("captured", "2026-12-30T19:30:00"),
        ("checked_at", "2027-01-04T09:59:59+09:00"),
        ("checked_at", "2026-12-31T08:01:00+09:00"),
        ("reference_closes_krw", {"069500": 50_000}),
    ],
)
def test_reject_stale_incomplete_or_future_preview(key, value):
    with pytest.raises(ValueError):
        freeze({**preview(), key: value}, inventory(), first_session=DAY, now=stamp("09:30"))


@pytest.mark.parametrize("day", ["2027-01-01", "2027-01-05"])
def test_funding_cannot_start_on_holiday_or_in_future(day):
    with pytest.raises(ValueError):
        freeze(preview(), inventory(), first_session=day, now=stamp("09:30"))


@pytest.mark.parametrize(
    "signal", [{"leveraged_fraction": 0.5}, {"guard": 1}, {"emergency": True}, {"guard": True}]
)
def test_verified_preview_must_match_the_current_model(signal):
    with pytest.raises(ValueError):
        freeze(preview(**signal), inventory(), first_session=DAY, now=stamp("09:30"))


def test_freeze_closes_at_the_actual_first_open_of_the_year():
    with pytest.raises(ValueError):
        freeze(preview(), inventory(), first_session=DAY, now=stamp("10:00"))


@pytest.mark.parametrize(
    "bad",
    [
        lot(0),
        lot(-1),
        lot(True),
        lot(1_000_000, {"069500": 1}),
        dict(lot(), reserved=1, available=999_999),
        dict(lot(), reserved_sales={"069500": 2}),
        dict(lot(), holdings={"005930": 1}),
        dict(lot(), holdings={"069500": False}),
        dict(lot(), available=2_000_000),
    ],
)
def test_initial_activation_needs_new_funding_only(bad):
    funds = inventory()
    funds["plain"][4] = bad
    with pytest.raises(ValueError):
        freeze(preview(), funds, first_session=DAY, now=stamp("09:30"))


def test_no_default_paper_cash_for_missing_lot():
    funds = inventory()
    funds["plain"].pop()
    with pytest.raises(ValueError):
        freeze(preview(), funds, first_session=DAY, now=stamp("09:30"))


def quotes(t="10:00", **updates):
    return {
        symbol: {"bid": p - 5, "ask": p, "as_of": stamp(t).isoformat(), **updates.get(symbol, {})}
        for symbol, p in PRICES.items()
    }


def test_existing_positions_produce_deltas_and_pending_buys_are_not_duplicated():
    funds = inventory()
    funds["plain"][1] = lot(500_000, {"069500": 2})
    frozen = freeze(preview(), funds, first_session="2026-12-30", now=stamp("09:30"))
    rows = deltas(frozen, funds, window="open", quotes=quotes(), now=stamp("10:00"))
    assert [r for r in rows if r["strategy"] == "plain"] == [
        {"strategy": "plain", "lot": 1, "side": "buy", "symbol": "069500", "quantity": 3, "limit_price": 100_000},
        {"strategy": "plain", "lot": 1, "side": "buy", "symbol": "114260", "quantity": 1, "limit_price": 100_000},
    ]
    funds["plain"][1].update(reserved=300_500, available=199_500)
    rows = deltas(frozen, funds, window="open", quotes=quotes(), now=stamp("10:00"))
    assert rows and all(r["strategy"] == "leveraged" for r in rows)


@pytest.mark.parametrize(
    "window, clock",
    [
        ("open", "09:00"),
        ("open", "09:59:59"),
        ("open", "10:01"),
        ("close", "15:19:59"),
        ("close", "15:30"),
        ("late", "15:20"),
    ],
)
def test_dont_advance_or_catch_up_outside_the_window(window, clock):
    funds = inventory()
    frozen = freeze(preview(), funds, first_session=DAY, now=stamp("09:30"))
    with pytest.raises(ValueError):
        deltas(frozen, funds, window=window, quotes=quotes(clock), now=stamp(clock))


def test_expire_at_the_end_of_the_session():
    funds = inventory()
    frozen = freeze(preview(), funds, first_session=DAY, now=stamp("09:30"))
    with pytest.raises(ValueError):
        deltas(
            frozen,
            funds,
            window="open",
            quotes={k: dict(v, as_of=stamp("09:00").replace(day=5)) for k, v in quotes().items()},
            now=stamp("09:00").replace(day=5),
        )


@pytest.mark.parametrize(
    "bad",
    [
        {"bid": 100_001},
        {"bid": 0},
        {"ask": True},
        {"ask": 100_000.5},
        {"as_of": stamp("10:00:01")},
        {"as_of": stamp("09:59:59")},
        {"as_of": None},
    ],
)
def test_fail_closed_on_unusable_quote(bad):
    funds = inventory()
    frozen = freeze(preview(), funds, first_session=DAY, now=stamp("09:30"))
    with pytest.raises(ValueError):
        deltas(frozen, funds, window="open", quotes=quotes(**{"069500": bad}), now=stamp("10:00"))


def test_close_auction_uses_only_fresh_quotes_in_that_window():
    funds = inventory()
    frozen = freeze(preview(day1=-0.1), funds, first_session=DAY, now=stamp("09:30"))
    assert not deltas(frozen, funds, window="open", quotes=quotes(), now=stamp("10:00"))
    q = quotes("15:20")
    assert deltas(frozen, funds, window="close", quotes=q, now=stamp("15:20:05"))
    with pytest.raises(ValueError):
        deltas(frozen, funds, window="close", quotes=q, now=stamp("15:20:06"))


def test_sell_at_bid_before_buy_until_actual_settlement():
    funds = inventory()
    funds["plain"][1] = lot(0, {"069500": 10})
    frozen = freeze(
        preview(guard=True, day1=-0.1, leveraged_fraction=0), funds, first_session="2026-12-30", now=stamp("09:30")
    )
    sell = deltas(frozen, funds, window="open", quotes=quotes(), now=stamp("10:00"))
    assert sell == [
        {"strategy": "plain", "lot": 1, "side": "sell", "symbol": "069500", "quantity": 7, "limit_price": 99_995}
    ]
    funds["plain"][1]["reserved_sales"]["069500"] = 7
    assert not deltas(frozen, funds, window="open", quotes=quotes(), now=stamp("10:00"))
    funds["plain"][1] = lot(199_000, {"069500": 8})
    (row,) = deltas(frozen, funds, window="open", quotes=quotes(), now=stamp("10:00"))
    assert row["side"] == "sell" and row["quantity"] == 5
    funds["plain"][1] = lot(690_000, {"069500": 3})
    (row,) = deltas(frozen, funds, window="open", quotes=quotes(), now=stamp("10:00"))
    assert row["side"] == "buy" and row["symbol"] == "114260" and row["quantity"] == 5


def test_price_jump_cannot_increase_units_or_spend_another_lots_cash():
    funds = inventory()
    frozen = freeze(preview(), funds, first_session=DAY, now=stamp("09:30"))
    q = quotes(**{"069500": {"ask": 200_000}})
    plain = [
        r for r in deltas(frozen, funds, window="open", quotes=q, now=stamp("10:00")) if r["strategy"] == "plain"
    ]
    assert [(r["symbol"], r["quantity"]) for r in plain] == [("069500", 4), ("114260", 1)]
    q = quotes(**{"069500": {"bid": 20_000, "ask": 20_005}})
    rows = deltas(frozen, funds, window="open", quotes=q, now=stamp("10:00"))
    assert rows[0]["quantity"] == 7


def test_only_filled_plain_shares_at_bid_can_support_leverage_at_ask():
    funds = inventory()
    frozen = freeze(preview(), funds, first_session=DAY, now=stamp("09:30"))
    q = quotes(**{"069500": {"bid": 70_000, "ask": 70_005}, "122630": {"bid": 89_995, "ask": 90_000}})
    rows = deltas(frozen, funds, window="open", quotes=q, now=stamp("10:00"))
    assert not any(r["symbol"] == "122630" for r in rows)
    funds["leveraged"][0] = lot(850_000, {"069500": 2})
    rows = deltas(frozen, funds, window="open", quotes=q, now=stamp("10:00"))
    assert [(r["quantity"], r["limit_price"]) for r in rows if r["symbol"] == "122630"] == [(4, 90_000)]
    funds["leveraged"][4] = lot(50_000, {"069500": 1, "122630": 5})
    rows = deltas(frozen, funds, window="open", quotes=q, now=stamp("10:00"))
    assert [r["quantity"] for r in rows if r["symbol"] == "122630"] == [2]


def test_emergency_converts_only_owned_leverage_across_other_slots():
    funds = inventory()
    funds["leveraged"][2] = lot(100_000, {"069500": 3, "122630": 5})
    funds["leveraged"][4] = lot(20_000, {"069500": 2, "122630": 3})
    frozen = freeze(
        preview(emergency=True, leveraged_fraction=0), funds, first_session="2026-12-30", now=stamp("09:30")
    )
    rows = deltas(frozen, funds, window="open", quotes=quotes(), now=stamp("10:00"))
    assert [(r["lot"], r["quantity"]) for r in rows if r["side"] == "sell"] == [(2, 5), (4, 3)]
    assert not [r for r in rows if r["lot"] in (2, 4) and r["side"] == "buy"]


def test_unknown_reservation_in_sibling_lot_cannot_finance_more_leverage():
    funds = inventory()
    frozen = freeze(preview(), funds, first_session=DAY, now=stamp("09:30"))
    funds["leveraged"][0] = lot(790_000, {"069500": 2})
    funds["leveraged"][3].update(reserved=500_000, available=500_000)
    rows = deltas(frozen, funds, window="open", quotes=quotes(), now=stamp("10:00"))
    assert all(r["symbol"] != "122630" for r in rows)
    assert any(r["strategy"] == "plain" for r in rows)


@pytest.mark.parametrize("qty", [1, 6])
def test_unrelated_holdings_change_cannot_expand_or_reverse_a_frozen_order(qty):
    funds = inventory()
    funds["plain"][1] = lot(500_000, {"069500": 2})
    frozen = freeze(preview(), funds, first_session="2026-12-30", now=stamp("09:30"))
    funds["plain"][1]["holdings"]["069500"] = qty
    with pytest.raises(ValueError):
        deltas(frozen, funds, window="open", quotes=quotes(), now=stamp("10:00"))


def test_rebalance_never_accepts_a_mutated_session_or_unknown_window():
    funds = inventory()
    frozen = freeze(preview(), funds, first_session=DAY, now=stamp("09:30"))
    frozen["session"] = "2027-01-05"
    with pytest.raises(ValueError):
        deltas(
            frozen,
            funds,
            window="open",
            quotes={k: dict(v, as_of=stamp("09:00").replace(day=5)) for k, v in quotes().items()},
            now=stamp("09:00").replace(day=5),
        )


def test_reduce_leveraged_leg_before_selling_supporting_ordinary_shares():
    funds = inventory()
    funds["leveraged"][1] = lot(100_000, {"069500": 3, "122630": 10})
    frozen = freeze(
        preview(broad=0, guard=True, emergency=True, leveraged_fraction=0, day1=-0.1),
        funds,
        first_session="2026-12-30",
        now=stamp("09:30"),
    )
    rows = deltas(frozen, funds, window="open", quotes=quotes(), now=stamp("10:00"))
    assert [(r["symbol"], r["quantity"]) for r in rows if r["strategy"] == "leveraged"] == [("122630", 10)]
    funds["leveraged"][1] = lot(590_000, {"069500": 3})
    rows = deltas(frozen, funds, window="open", quotes=quotes(), now=stamp("10:00"))
    assert [(r["symbol"], r["quantity"]) for r in rows if r["strategy"] == "leveraged"] == [("069500", 3)]


def test_emergency_conversion_can_precede_separately_frozen_close_trade():
    funds = inventory()
    funds["leveraged"][1] = lot(100_000, {"069500": 3, "122630": 10})
    frozen = freeze(
        preview(broad=0, guard=True, emergency=True, leveraged_fraction=0, day1=0.1),
        funds,
        first_session="2026-12-30",
        now=stamp("09:30"),
    )
    assert [r["when"] for r in frozen["targets"]["leveraged"]] == ["open", "close"]
    funds["leveraged"][1] = lot(90_000, {"069500": 8})
    rows = deltas(frozen, funds, window="close", quotes=quotes("15:25"), now=stamp("15:25"))
    assert [(r["side"], r["symbol"], r["quantity"]) for r in rows] == [("sell", "069500", 8)]


def test_half_sizes_same_verified_signal_without_changing_the_plain_book_or_study():
    funds = inventory()
    evidence = preview()
    study = freeze(evidence, funds, first_session=DAY, now=stamp("09:30"))
    half = freeze_half(evidence, funds, first_session=DAY, now=stamp("09:30"))
    assert evidence == preview()
    assert funds == inventory()
    assert study["targets"]["plain"] == half["targets"]["plain"]
    assert study["targets"]["leveraged"][0]["shares"] == [2, 10, 1]
    assert half["targets"]["leveraged"][0] == {
        "slot": 0, "when": "open", "shares": [4, 6, 1], "fraction": 0.5,
    }
    assert half["executable"] is False
    with pytest.raises(ValueError):
        freeze_half(preview(leveraged_fraction=0.5), funds, first_session=DAY, now=stamp("09:30"))


def test_half_refuses_mixed_policies_and_an_upgraded_target():
    funds = inventory()
    study = freeze(preview(), funds, first_session=DAY, now=stamp("09:30"))
    half = freeze_half(preview(), funds, first_session=DAY, now=stamp("09:30"))
    with pytest.raises(ValueError):
        deltas_half(study, funds, window="open", quotes=quotes(), now=stamp("10:00"))
    with pytest.raises(ValueError):
        deltas(half, funds, window="open", quotes=quotes(), now=stamp("10:00"))
    half["targets"]["leveraged"] = study["targets"]["leveraged"]
    with pytest.raises(ValueError):
        deltas_half(half, funds, window="open", quotes=quotes(), now=stamp("10:00"))


def test_half_caps_filled_equity_at_bid_against_leverage_at_ask_and_sibling_drift():
    funds = inventory()
    plan = freeze_half(preview(), funds, first_session=DAY, now=stamp("09:30"))
    q = quotes(**{"069500": {"bid": 70_000, "ask": 75_000}, "122630": {"bid": 65_000, "ask": 75_000}})

    def additions():
        rows = deltas_half(plan, funds, window="open", quotes=q, now=stamp("10:00"))
        return [r["quantity"] for r in rows if r["symbol"] == "122630"]

    assert not additions()
    funds["leveraged"][0] = lot(775_000, {"069500": 3})
    assert not additions()
    funds["leveraged"][0] = lot(700_000, {"069500": 4})
    assert additions() == [3]
    funds["leveraged"][4] = lot(100_000, {"069500": 1, "122630": 2})
    assert additions() == [2]
    funds["leveraged"][0] = lot(550_000, {"069500": 4, "122630": 2})
    assert not additions()
    funds["leveraged"][4] = lot()
    funds["leveraged"][3].update(reserved=5, available=999_995)
    assert not additions()


def test_half_keeps_remaining_plain_support_when_a_spread_opens_during_reduction():
    funds = inventory()
    funds["leveraged"][1] = lot(100_000, {"069500": 6, "122630": 6})
    frozen = freeze_half(preview(broad=.6, day1=-.1), funds, first_session="2026-12-30", now=stamp("09:30"))
    target = frozen["targets"]["leveraged"][0]
    assert target["shares"][:2] == [4, 6]
    q = quotes(**{"069500": {"bid": 80_000}, "122630": {"ask": 65_000}})
    rows = deltas_half(frozen, funds, window="open", quotes=q, now=stamp("10:00"))
    assert [(r["side"], r["symbol"], r["quantity"]) for r in rows if r["strategy"] == "leveraged"] == [
        ("sell", "069500", 1)
    ]


def test_half_emergency_unwinds_held_leverage_first_even_when_already_over_cap():
    funds = inventory()
    funds["leveraged"][1] = lot(100_000, {"069500": 3, "122630": 10})
    funds["leveraged"][4] = lot(100_000, {"069500": 2, "122630": 6})
    frozen = freeze_half(
        preview(broad=0, guard=True, emergency=True, leveraged_fraction=0, day1=-0.1),
        funds, first_session="2026-12-30", now=stamp("09:30"),
    )
    rows = deltas_half(frozen, funds, window="open", quotes=quotes(), now=stamp("10:00"))
    assert sorted((r["lot"], r["side"], r["symbol"], r["quantity"]) for r in rows if r["strategy"] == "leveraged") == [
        (1, "sell", "122630", 10), (4, "sell", "122630", 6)
    ]


def test_half_rejects_duplicate_frozen_lot_before_it_can_allocate_twice():
    funds = inventory()
    frozen = freeze_half(preview(), funds, first_session=DAY, now=stamp("09:30"))
    frozen["targets"]["leveraged"] *= 2
    with pytest.raises(ValueError):
        deltas_half(frozen, funds, window="open", quotes=quotes(), now=stamp("10:00"))


def test_half_does_not_infer_a_policy_change_when_settled_holdings_have_no_fraction():
    funds = inventory()
    funds["leveraged"][1] = lot(100_000, {"069500": 4, "122630": 8, "114260": 1})
    frozen = freeze_half(preview(), funds, first_session="2026-12-30", now=stamp("09:30"))
    assert not frozen["targets"]["leveraged"]


@pytest.mark.parametrize("fraction", [0, 0.75])
def test_half_requires_its_policy_marker_even_for_a_defensive_signal(fraction):
    funds = inventory()
    frozen = freeze_half(preview(leveraged_fraction=fraction), funds, first_session=DAY, now=stamp("09:30"))
    del frozen["leverage_cap"]
    with pytest.raises(ValueError):
        deltas_half(frozen, funds, window="open", quotes=quotes(), now=stamp("10:00"))
    if fraction:
        with pytest.raises(ValueError):
            deltas(frozen, funds, window="open", quotes=quotes(), now=stamp("10:00"))
