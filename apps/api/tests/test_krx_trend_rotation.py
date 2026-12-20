import numpy as np
import pandas as pd
import pytest

from app.krx_archive import trend_rotation as study


def test_detection_requires_two_price_checks_through_close_only():
    prices = pd.Series([100.0] * 20 + [112.0, 96.0, 100.0, 101.0])
    assert study.price_state(prices).tail(5).tolist() == [0, 1, -1, 0, 1]
    pd.testing.assert_series_equal(
        study.price_state(prices[:-3]), study.price_state(prices)[:-3]
    )


def test_detection_label_begins_after_last_equal_low_and_requires_full_horizon():
    price = pd.Series([101] * 20 + [100, 100] + [105] * 41 + [110] * 15)
    y = study.recent_turns(price, 42)
    assert y[21, 0] == 0
    np.testing.assert_array_equal(y[22:32, 0], np.ones(10))
    assert y[32, 0] == 0
    assert np.isnan(y[-42:]).all()


def test_close_predictions_stay_fixed_after_a_future_price_shock():
    from app.krx_archive.sessions import FIRST_DAY, trading_days

    dates = pd.to_datetime(trading_days(FIRST_DAY, pd.Timestamp("2023-07-24").date()))
    t = np.arange(len(dates))
    p = pd.DataFrame(
        {
            "date": dates,
            "ic": 100 + np.sin(t),
            "stock_close": 100 + 10 * np.sin(t / 18) + np.cos(t / 7),
            "k_thrust5": np.sin(t) / 10,
        }
    )
    trial = study.detect(p)
    assert trial.date.iloc[0].year == 2016
    p.loc[p.index[-30:], "stock_close"] *= 0.65
    after = study.detect(p)
    pd.testing.assert_frame_equal(trial.iloc[:-30], after.iloc[:-30])
    assert trial.original_rally42.between(0, 1).all()
    assert trial.price_fall63.between(0, 1).all()


def test_two_size_groups_must_confirm_the_price_direction():
    frame = pd.DataFrame(
        {
            "stock_close": [100.0] * 20 + [102.0, 103.0, 95.0],
            "large_above20": [0.7] * 23,
            "mid_above20": [0.1] * 21 + [0.6, 0.4],
            "small_above20": [0.5] * 22 + [0.2],
        }
    )
    assert study.confirmed_state(frame).tail(3).tolist() == [0, 1, -1]
    frame.loc[22, "mid_above20"] = np.nan
    with pytest.raises(ValueError):
        study.confirmed_state(frame)


def _history():
    from app.krx_archive.sessions import FIRST_DAY, trading_days

    dates = pd.to_datetime(trading_days(FIRST_DAY, pd.Timestamp("2023-07-24").date()))
    t = np.arange(len(dates))
    price = np.round(100 + 11 * np.sin(t / 18) + np.cos(t / 7), 2)
    return pd.DataFrame(
        {
            "date": dates,
            "ic": price,
            "stock_close": price,
            "stock_open": price + 0.13,
            "bond_open": 104.0,
            "bond_close": 104.1,
            "k_thrust5": np.sin(t) / 10,
            "k_above20": 0.5 + np.sin(t / 33) * 0.2,
            "k_turn_breadth20": 0.3 + np.cos(t / 6) * 0.15,
            "usdkrw_r20": np.sin(t / 43) * 0.08,
            "k_nhnl60": np.cos(t / 32) * 0.2,
            "large_above20": 0.7,
            "mid_above20": 0.3,
            "small_above20": 0.4,
        }
    )


def test_forward_scores_match_previous_study_and_do_not_train_on_test_prices():
    from app.krx_archive import reversal_study

    frame = _history()
    frame["k_turn_rel20"] = frame["k_top10_shift20"] = frame["k_hot_nh60"] = 0.01
    scores = study.continuation(frame)
    old = reversal_study.etf_forecast(frame)
    test = scores[scores.date.dt.year >= 2023]
    for key in ["original_up63", "trend_sustained_bull42", "trend_sustained_bear63"]:
        np.testing.assert_allclose(test[key], old[key], atol=1e-12)
    assert scores.internal_win63.between(0, 1).all()
    frame.loc[frame.date.dt.year >= 2023, "bond_close"] *= 2
    pd.testing.assert_frame_equal(study.continuation(frame), scores)


def test_defense_persists_until_recovery_even_when_the_old_high_rolls_off():
    price = pd.Series([100.0] * 20 + [91.0] * 22 + [93.0, 95.0])
    flag = study.defense(price)
    assert not flag[19]
    assert flag.iloc[20:42].all()
    assert not flag[42]
    assert not flag[43]


def test_targets_respect_the_drawdown_override_and_calendar():
    f = _history()
    targets = study.targets(f)
    assert targets.date.is_unique
    assert targets.drop(columns="date").apply(lambda v: v.between(0, 1)).all().all()
    assert (targets.price_full_guard <= targets.price_full).all()
    assert (targets.price_full_guard < targets.price_full).any()
    f.loc[2900, "stock_close"] = 0
    with pytest.raises(ValueError):
        study.targets(f)


def test_truncated_replay_does_not_change_an_earlier_portfolio():
    frame = _history()
    all_targets = study.targets(frame)
    pd.testing.assert_frame_equal(
        study.targets(frame.iloc[:-21]), all_targets.iloc[:-21]
    )
    assert all_targets.shape[1] == 65
    with pytest.raises(ValueError):
        study.targets(frame.drop(300))


def test_drawdown_wins_even_when_a_rebound_starts_below_the_threshold():
    close = pd.Series([110.0] + [90.0] * 18 + [95.0])
    assert study.price_state(close).iloc[-1] == 1
    assert study.defense(close).iloc[-1]
