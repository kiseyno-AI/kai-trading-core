"""Offline session timing and mature outcome tests."""

import numpy as np
import pandas as pd
import pytest

from app.krx_archive import session_edge as study


def test_late_buy_requires_rising_price_and_more_volume_with_no_fill_imputation():
    data = pd.DataFrame(
        {
            "r30": [0.01, -0.01, 0.02, 0.01, np.nan, 0.01],
            "v30": [110, 110, 100, 110, 110, 110],
            "vprev30": [100, 100, 100, 0, 100, 100],
            "full60": [1, 1, 1, 1, 1, 0],
        }
    )
    assert study.late_recovery(data).tolist() == [
        True,
        False,
        False,
        False,
        False,
        False,
    ]


def test_no_stale_or_late_observations_in_morning_window():
    sessions = pd.DatetimeIndex(
        ["2026-07-03", "2026-07-06", "2026-07-07", "2026-07-08"]
    )
    timestamps = pd.DatetimeIndex(
        ["2026-07-04 05:00", "2026-07-07 08:31", "2026-07-08 08:30"],
        tz="Asia/Seoul",
    )
    points = pd.Series([0.02, -0.05, 0.01], index=timestamps.tz_convert("UTC"))
    observed = study.before_open(sessions, points)
    assert observed.isna().tolist() == [True, False, True, False]
    assert observed.dropna().tolist() == [0.02, 0.01]
    with pytest.raises(ValueError):
        study.before_open(sessions, points.tz_localize(None))


def test_decline_is_relative_to_bonds_and_uses_next_open_not_signal_open():
    # Today's 80 is irrelevant. Following entry at 100, equity falls to 94.
    stock = np.r_[80.0, 100.0, np.full(42, 94.0)]
    y = study.persistent_decline(stock, np.ones(44))
    assert y[0] == 1 and np.isnan(y[1:]).all()
    assert study.persistent_decline(stock, stock)[0] == 0
    # A late fall without 28 underwater sessions does not qualify.
    stock[2:17] = 101.0
    assert study.persistent_decline(stock, np.ones(44))[0] == 0
    with pytest.raises(ValueError):
        study.persistent_decline(stock, np.zeros(44))


def test_risk_fit_does_not_learn_from_outcomes_that_extend_into_test():
    from datetime import date

    from app.krx_archive.sessions import FIRST_DAY, trading_days

    dates = trading_days(FIRST_DAY, date(2023, 6, 30))
    i = np.arange(len(dates))
    price = 100 + 10 * np.cos(i / 20.0)
    f = pd.DataFrame(
        {
            "date": pd.to_datetime(dates),
            "ic": price,
            "stock_open": price,
            "stock_close": price,
            "bond_open": 100.0,
            "k_above20": 0.5,
            "k_above60": 0.5,
            "k_nhnl60": 0.0,
        }
    )
    scores = study.decline_risk(f)
    f.loc[f.date.dt.year == 2023, "stock_open"] *= 1.5
    pd.testing.assert_frame_equal(scores, study.decline_risk(f))
    test = scores[scores.date.dt.year == 2023]
    assert test.base_rate.nunique() == 1
    assert test.breadth.between(0, 1).all()
    assert test.price.nunique() > 1


def test_no_feed_and_no_mature_history_cannot_create_signals():
    sessions = pd.date_range("2026-01-05", periods=2)
    empty = pd.Series(index=pd.DatetimeIndex([], tz="UTC"), dtype=float)
    assert study.before_open(sessions, empty).isna().all()
    assert np.isnan(study.persistent_decline(np.ones(43), np.ones(43))).all()
    with pytest.raises(ValueError):
        study.before_open(sessions[::-1], empty)
