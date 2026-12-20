"""Public behavioral checks for delayed ETF paper re-entry research."""

import numpy as np
import pandas as pd
import pytest

from app.krx_archive import trend_reentry as study


def market():
    # High volatility leaves room to raise the risk budget.
    close = 100 + np.arange(60) % 2 * 5 + np.arange(60) * 0.4
    return pd.DataFrame(
        {
            "stock_close": close,
            "large_above20": 0.7,
            "mid_above20": 0.6,
            "small_above20": 0.3,
            "price_sustained_bull42": 0.30,
            "price_sustained_bull63": 0.20,
        },
        index=pd.bdate_range("2020-01-01", periods=60),
    )


def test_extra_budget_requires_both_the_forecast_and_broad_participation():
    df = market()
    weights = study.budget(df)
    assert weights.boost.iloc[-1] == pytest.approx(weights.base.iloc[-1] * 1.2)
    for key in ("price_sustained_bull42", "mid_above20"):
        modified = df.copy()
        modified.loc[modified.index[-1], key] = 0.10
        t = study.budget(modified)
        assert t.boost.iloc[-1] == t.base.iloc[-1]


def test_defense_limits_equity_by_distinct_risk_conditions():
    dates = pd.bdate_range("2019-01-01", periods=205)
    p = pd.DataFrame(
        {
            "stock_close": [100.0] * 200 + [105.0, 101.0, 99.0, 90.0, 88.0],
            "large_above20": 0.6,
            "mid_above20": 0.6,
            "small_above20": 0.3,
        },
        index=dates,
    )
    p.loc[dates[-1], "mid_above20"] = 0.4
    cap = study.defensive_cap(p)
    assert cap.iloc[:199].isna().all()
    assert cap.tail(5).tolist() == [1.0, 1.0, 0.50, 0.25, 0.0]


def test_recovery_needs_both_prior_losers_and_traded_value():
    p = pd.DataFrame(
        {
            "stock_close": [100, 101, 102, 103, 104, 102],
            "loser_adv": [0.6, 0.54, 0.55, 0.55, 0.55, 0.8],
            "up_value": [0.7, 0.55, 0.54, 0.55, 0.55, 0.7],
            "loser_n": [30, 30, 30, 30, 4, 40],
        }
    )
    assert study.rebound(p).tolist() == [False, False, False, True, False, False]


def test_only_reenter_after_scheduled_defense_and_once_per_spell():
    target = pd.Series([1.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 1.0, 0.0, 0.0, 1.0])
    scheduled = pd.Series(
        [True, False, True, False, True, False, True, True, True, False, True]
    )
    pulse = pd.Series([False] + [True] * 10)
    result = study.reentry_plan(target, target.eq(0), pulse, scheduled)
    assert result.index[result.extra].tolist() == [3, 9]
    assert result.equity.iloc[3] == 0.25
    assert result.equity.iloc[4] == 0.0
    assert result.equity.iloc[7] == 1.0


def test_signals_are_stable_when_new_prices_arrive():
    p = pd.concat([market()] * 5, ignore_index=True)
    p["loser_adv"] = p["up_value"] = 0.7
    p["loser_n"] = 400

    def plan(frame):
        cap = study.defensive_cap(frame)
        w = study.budget(frame).boost.clip(upper=cap)
        selected = w.index[200:]
        return study.reentry_plan(
            w.loc[selected],
            (cap <= 0.25).loc[selected],
            study.rebound(frame).loc[selected],
            pd.Series(selected % 5 == 0, index=selected),
        )

    first = plan(p.iloc[:-20])
    pd.testing.assert_frame_equal(plan(p).iloc[:-20], first)


def test_partial_reentry_never_shrinks_a_larger_position():
    t = pd.Series([0.5, 0.5, 0.3, 0.7])
    mask = t.gt(0)
    q = study.reentry_plan(t, mask, mask, mask)
    np.testing.assert_allclose(q.equity, t)
    assert not q.extra.any()
    with pytest.raises(ValueError):
        study.reentry_plan(t, mask, mask.iloc[::-1], mask)
    with pytest.raises(ValueError):
        study.reentry_plan(t, mask, mask, mask, fraction=1.1)


def test_incomplete_input_cannot_promote_missing_to_recovery():
    f = market()
    f["loser_n"] = 40
    f["loser_adv"] = 0.8
    f["up_value"] = np.nan
    assert not study.rebound(f).any()
    f.loc[f.index[-1], "price_sustained_bull63"] = np.nan
    with pytest.raises(ValueError):
        study.budget(f)
