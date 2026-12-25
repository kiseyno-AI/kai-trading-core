from math import sin

import pytest

from app.krx_archive.guard_signal import signal
from app.krx_archive.sessions import xkrx


def _models():
    return {
        key: {"mean": [0.0] * n, "scale": [1.0] * n, "beta": [0.0] * (n + 1), "rate": 0.3}
        for key, n in [("risk", 6), ("bull42", 4), ("bull63", 4), ("day1", 11)]
    }


def _history():
    days = xkrx().sessions_in_range("2021-01-04", "2024-01-05")
    return [
        {
            "date": str(day.date()),
            "stock_open": 100.0,
            "stock_close": 100.0 + 0.1 * sin(i),
            "bond_open": 100.0,
            "bond_close": 100.0,
            "ic": 100.0 + sin(i),
            "k_above20": 0.6,
            "k_above60": 0.5,
            "k_nhnl60": 0.1,
            "large_above20": 0.6,
            "mid_above20": 0.4,
            "small_above20": 0.7,
            "top2_weight": 0.2,
            "oc_adv": 0.3,
            "oc_up_value": 0.4,
            "oc_clv": 0.6,
        }
        for i, day in enumerate(days)
    ]


def test_previous_month_guard_is_frozen_while_daily_models_keep_running():
    rows = _history()
    dec = next(r for r in reversed(rows) if r["date"].startswith("2023-12"))
    dec["ic"] = 80.0
    plan = signal(rows, _models())
    assert plan["reference_day"] == dec["date"]
    assert plan["guard"] is True
    assert plan["index_close"] == 80.0 < plan["ma126"]
    assert plan["vol20"] > 0.20
    # Constant risk probability equals its own historical quartile for >5 days.
    assert plan["broad"] == 0.5
    assert plan["day1"] == pytest.approx(0.2)
    rows[-1]["ic"] = 200.0
    assert signal(rows, _models()) == plan


def test_monthly_serial_correlation_can_trigger_without_a_volatility_spike():
    rows = _history()
    # Persistent monthly declines, with just one small step in each month.
    months = sorted({row["date"][:7] for row in rows})
    for row in rows:
        row["ic"] = 110.0 - 0.01 * months.index(row["date"][:7]) ** 2
    result = signal(rows, _models())
    assert result["vol20"] < 0.20
    assert result["corr24"] > 0
    assert result["guard"] is True
    for row in rows:
        row["ic"] = 110.0 + 0.01 * months.index(row["date"][:7]) ** 2
    assert signal(rows, _models())["guard"] is False


def test_broad_defense_and_relief_stick_until_new_lows_reset_relief():
    rows = _history()
    for i, r in enumerate(rows[-30:]):
        r["stock_close"] = 90.0 + 0.05 * sin(i)
        r["k_above20"] = 0.4
    assert signal(rows[:-3], _models())["broad"] == 0.25
    rows[-3].update(stock_close=91.0, k_above20=0.6)
    assert signal(rows[:-1], _models())["broad"] == 0.5
    rows[-1].update(stock_close=89.0)
    assert signal(rows, _models())["broad"] == 0.25


def test_missing_session_invalid_inputs_and_degenerate_fit_fail_closed():
    rows = _history()
    with pytest.raises(ValueError, match="noncontiguous"):
        signal(rows[:-2] + rows[-1:], _models())
    with pytest.raises(ValueError, match="noncontiguous"):
        signal(rows + rows[-1:], _models())
    with pytest.raises(ValueError, match="26 prior"):
        signal(rows[-400:], _models())
    models = _models()
    models["day1"]["scale"][2] = 0.0
    with pytest.raises(ValueError, match="frozen model"):
        signal(rows, models)
    rows[-1]["oc_up_value"] = float("nan")
    with pytest.raises(ValueError, match="market inputs"):
        signal(rows, _models())


def test_timing_uses_frozen_prior_and_the_latest_intraday_observation():
    rows = _history()
    models = _models()
    models["day1"]["beta"][7] = 2.0  # Up-turnover share less up-count share.
    rows[-1]["oc_up_value"] = 0.8
    assert signal(rows, models)["day1"] == pytest.approx(0.7310585786300049 - 0.3)


def test_missing_timing_evidence_expires_after_five_sessions():
    rows = _history()
    target = signal(rows, _models())
    rows[-6]["oc_adv"] = None
    assert signal(rows, _models()) == target
    rows[-5]["oc_adv"] = None
    with pytest.raises(ValueError, match="market inputs"):
        signal(rows, _models())


def test_guard_review_uses_yesterdays_target_and_includes_first_purchase_cost():
    from app.krx_archive.guard_review import review

    history = _history()
    # One session. Prior close determines the order, even after an overnight price jump.
    first = history[-1]
    first.update(stock_open=120., stock_close=120., bond_open=100., bond_close=100.)
    report = review(history, _models(), start=first["date"])
    assert report["first"] == report["last"] == "2024-01-05"
    assert report["promotion_allowed"] is False
    assert report["accounts"]["baseline"]["cost_krw"] > 0
    assert report["accounts"]["baseline"]["net_pct"] == pytest.approx(
        -report["accounts"]["baseline"]["cost_krw"] / 100_000
    )
    assert report["pairs"]["asymmetric-baseline"]["raw"]["sessions"] == 1
    assert report["pairs"]["asymmetric-baseline"]["raw"]["ci95_bps"] is None
    assert report["pairs"]["asymmetric-baseline"]["beta_adjusted"]["sessions"] == 0
    assert review(history, _models(), start="2024-01-04")["pairs"]["guarded-baseline"]["raw"]["sessions"] == 2
    with pytest.raises(ValueError):
        review(history, _models(), start="2022-01-03")
    with pytest.raises(ValueError):
        review(history[:-2] + history[-1:], _models(), start=first["date"])


def test_guard_market_adjustment_fits_only_past_returns_and_keeps_intercept():
    import pandas as pd

    from app.krx_archive.guard_review import compare

    dates = xkrx().sessions_in_range("2024-01-02", "2024-05-01")[:61].strftime("%Y-%m-%d")
    market = pd.Series([-10., 10.] * 30 + [100.], index=dates)
    spread = 3. + 2. * market
    spread.iloc[-1] += 50.
    result = compare(spread, market)
    assert result["same_window_raw"]["mean_bps"] == 253.
    assert result["beta_adjusted"]["mean_bps"] == pytest.approx(53.)
    assert result["beta_adjusted"]["sessions"] == 1
    assert result["beta_adjusted_lag60"]["lag"] == 60
    with pytest.raises(ValueError):
        compare(spread, market.iloc[:-1])
