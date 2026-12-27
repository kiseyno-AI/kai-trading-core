from datetime import UTC, datetime, timedelta

import pytest

from app.analytics.short_breakout import estimate, replay
from app.analytics.wait_quote_tape import Book

NOW = datetime(2026, 12, 21, 0, tzinfo=UTC)
ROW = {
    "source_snapshot_id": 1,
    "symbol": "005930",
    "decision_agent_name": "short-term-decider",
    "holding_horizon_sessions": 3,
    "source_day": "2026-12-18",
    "publication_cutoff_verified": True,
    "source_created_at": "2026-12-18T22:00:00+09:00",
    "entry_session": "2026-12-21",
    "entry_session_open_at": NOW.isoformat(),
    "trigger_price": 10000,
    "chase_limit_price": 10100,
    "target_price": 11500,
    "stop_loss_price": 9700,
    "buy_direction": "at_or_above",
    "score": 4.5,
}


def history():
    return [
        ROW
        | {
            "source_snapshot_id": 10 + i,
            "source_day": f"2026-11-{day}",
            "outcome": "target_first",
            "entry_session": f"2026-11-{day + 1}",
            "source_created_at": f"2026-11-{day}T21:00:00+09:00",
            "entry_session_open_at": f"2026-11-{day + 1}T09:00:00+09:00",
            "horizon_end_at": "2026-12-01T15:30:00+09:00",
            "outcome_known_at": "2026-12-01T16:00:00+09:00",
            "entry_price": 10000,
            "exit_price": 11500,
        }
        for i, day in enumerate((11, 12, 16, 17, 18, 19))
    ]


def test_no_different_role_duration_or_unpublished_results_and_no_future_fill_in_features():
    atr = {i: 500 for i in range(100)}
    past = history()
    baseline = estimate(ROW, past, atr)
    assert baseline["net_pct"] > 0 and baseline["days"] == 6
    for extra in (
        {"holding_horizon_sessions": 5},
        {"decision_agent_name": "signal-decider"},
        {"horizon_end_at": "2026-12-21T05:00:00+09:00"},
        {"buy_direction": "at_or_below"},
    ):
        assert (
            estimate(
                ROW | {"entry_price": 1, "outcome": "stop_first"},
                past + [past[0] | extra],
                atr,
            )
            == baseline
        )
    for change in (
        {"outcome_known_at": "2026-12-19T11:00:00+09:00"},
        {"outcome": "censored"},
        {"outcome_known_at": None},
        {"publication_cutoff_verified": False},
    ):
        result = estimate(ROW, [past[0] | change, *past], atr)
        assert result["days"] == 5 and result["entered"] == 5
        assert result == estimate(ROW, past[1:], atr)
    assert estimate(ROW, past[:3], atr)["net_pct"] is None
    assert estimate(ROW, past, {})["net_pct"] is None
    assert estimate(ROW, past + [past[0] | {"source_snapshot_id": 30}], atr)[
        "net_pct"
    ] == pytest.approx(baseline["net_pct"])
    assert (
        estimate(
            ROW, [p | {"outcome": "timeout", "exit_price": 10000} for p in past], atr
        )["net_pct"]
        < 0
    )


def b(second, bid=10000, ask=10010, *, lag=0, qty=10):
    t = NOW + timedelta(seconds=second)
    return Book("005930", t, t + timedelta(seconds=lag), bid, ask, 30, qty)


def test_executable_confirmation_and_delayed_fill_use_current_depth_then_follow_exits():
    path = [b(0, ask=10030), b(1, ask=10020), b(3, ask=10010, qty=2), b(4, 9690, 9700)]
    result = replay([ROW], path, confirmations=2)
    assert result[1].price == 10010 and result[1].quantity == 2
    assert result[1].exit_for(2) == (9690, "stop_first")
    assert replay([ROW], path, confirmations=1)[1].price == 10020
    assert replay([ROW], path, confirmations=0)[1].price == 10030


@pytest.mark.parametrize(
    "path",
    [
        [b(0)],
        [b(0), b(1, ask=10020)],
        [b(0), b(0, lag=1)],
        [b(0), b(17)],
        [b(0), b(1, 10100, 10110)],
        [b(0), b(1, 9980, 9990), b(2)],
        [b(0), b(1, 9600, 9610), b(2), b(3)],
        [b(0), b(1, 9850, 10010)],
        [b(2), b(1, lag=2)],
        [b(0), b(1, lag=4)],
        [b(0), b(1, qty=0)],
        [b(0, lag=1.2), b(1, lag=1.3)],
    ],
)
def test_single_print_stale_or_interrupted_breakout_is_insufficient(path):
    assert replay([ROW], path, confirmations=1) == {}


def test_no_tape_after_entry_still_marks_until_third_close_and_no_fake_fills():
    from app.analytics.short_breakout import compare

    days = ["2026-12-21", "2026-12-22", "2026-12-23"]
    row = ROW | {"horizon_end_at": "2026-12-23T15:30:00+09:00"}
    bars = {(row["symbol"], d): (10000, 10100, 9900, 10000) for d in days}
    other = row | {"source_snapshot_id": 2, "symbol": "000660"}
    out = compare([row, other], days, bars, {1: 500, 2: 500}, {days[0]: [b(1), b(2)]})
    assert out["plans"] == 2 and out["estimable"] == 0
    assert out["policies"]["score_six"]["plans"] == 0
    assert out["policies"]["three_day_ev"]["plans"] == 0
    result = out["policies"]["all"]["confirmed"]
    assert result["entries"] == result["timeout"] == result["without_ask"] == 1
    assert result["open"] == 0 and result["return_pct"] < 0
    assert out["policies"]["all"]["delayed"]["entries"] == 0


def test_shortlist_can_be_evaluated_without_redistributing_the_other_reservations():
    from app.analytics.short_breakout import compare

    day = ROW["entry_session"]
    row = ROW | {"horizon_end_at": "2026-12-23T15:30:00+09:00", "score": 6}
    group = [row] + [
        row | {"symbol": f"{i:06d}", "score": 4, "source_snapshot_id": i}
        for i in range(10, 60)
    ]
    result = compare(
        group,
        [day],
        {("005930", day): (10000, 10500, 9900, 10400)},
        {},
        {day: [b(0, qty=300)]},
    )
    all_plans = result["policies"]["all"]["immediate"]
    selected = result["policies"]["score_six"]["immediate"]
    assert selected["fixed_reservation_pct"] == all_plans["return_pct"]
    assert 0 < selected["fixed_reservation_pct"] < selected["return_pct"]


def test_restatement_is_reported_without_rewriting_the_historical_signal():
    from app.analytics.short_breakout import close_audit

    bar = (10200, 10200, 9800, 9900)
    source = {(ROW["symbol"], ROW["source_day"]): bar}
    assert close_audit(ROW, {1: {"close": 10010}}, source) == "mismatch"
    assert close_audit(ROW, {1: {"close": 9900}}, source) == "aligned"
    assert close_audit(ROW, {1: {"close": None}}, source) == "missing"
    assert close_audit(ROW, {1: {"close": 9900}}, {}) == "missing"
    assert ROW["trigger_price"] == 10000


def test_multiple_plans_per_role_or_missing_window_are_not_silently_scored():
    from app.analytics.short_breakout import compare

    with pytest.raises(ValueError, match="one decision per symbol"):
        replay([ROW, ROW | {"source_snapshot_id": 42}], [b(0)], confirmations=0)
    with pytest.raises(ValueError, match="no closed sessions"):
        compare([], [], {}, {}, {})
