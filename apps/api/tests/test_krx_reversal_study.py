"""Public offline study contracts on a complete synthetic market history."""

import numpy as np
import pandas as pd
import pytest

from app.krx_archive import reversal_study as study
from app.krx_archive import turning_points
from app.krx_archive.sessions import FIRST_DAY, trading_days


def _panel():
    dates = pd.to_datetime(trading_days(FIRST_DAY, pd.Timestamp("2023-12-28").date()))
    t = np.arange(len(dates))
    price = np.round(200 + 16 * np.sin(t / 12) + 3 * np.cos(t / 4), 2)
    return pd.DataFrame(
        {
            "date": dates,
            "ic": price,
            "io": price + 0.11,
            "k_thrust5": 0.3 * np.sin(t / 11),
            "k_turn_breadth20": 0.4 + 0.2 * np.sin(t / 7),
            "k_turn_rel20": 0.1 * np.cos(t / 9),
            "k_top10_shift20": 0.1 * np.cos(t / 22),
            "k_nhnl60": 0.3 * np.cos(t / 5),
            "k_hot_nh60": 0.02 + 0.01 * np.cos(t / 16),
            "k_above20": 0.5 + 0.3 * np.sin(t / 12),
            "top2_weight": 0.25 + 0.04 * np.sin(t / 103),
        }
    )


def test_comparison_preserves_legacy_scores_and_never_peeks_at_future_prices():
    frame = _panel()
    scored = study.compare(frame)
    old = turning_points.parallel_forecast(frame)
    for side in ("peak", "trough"):
        np.testing.assert_allclose(scored["original_" + side], old[side], atol=1e-12)
        assert scored["expanded_" + side].between(0, 1).all()
    short = study.compare(frame.iloc[:-70])
    pd.testing.assert_frame_equal(scored.iloc[:-70], short)


def test_regime_threshold_is_fixed_at_the_pretest_distribution():
    frame = _panel()
    test = frame.date.dt.year >= 2023
    frame.loc[test, "top2_weight"] = 0.59
    scores = study.compare(frame)
    assert scores.concentrated.all()
    assert scores.out_of_range.all()
    assert scores.concentration_cut.nunique() == 1
    assert scores.concentration_cut.max() < 0.29
    for side in ("peak", "trough"):
        np.testing.assert_allclose(
            scores["blend_" + side],
            0.5 * (scores["split_" + side] + scores["expanded_" + side]),
        )


def test_invalid_concentration_cannot_be_silently_classified():
    frame = _panel()
    frame.loc[len(frame) - 1, "top2_weight"] = np.nan
    with pytest.raises(ValueError):
        study.compare(frame)


def test_single_regime_training_explicitly_uses_pooled_scores_for_unseen_regime():
    frame = _panel()
    frame["top2_weight"] = np.where(frame.date.dt.year < 2023, 0.23, 0.53)
    scores = study.compare(frame)
    for side in ("peak", "trough"):
        assert scores["fallback_" + side + "_used"].all()
        np.testing.assert_allclose(scores["split_" + side], scores["expanded_" + side])


def test_paths_use_next_open_and_truncate_events_that_are_not_confirmed():
    p = _panel()
    out = study.path_forecast(p)
    for side in ("peak", "trough"):
        cdf = out[[f"expanded_{side}_{i}" for i in range(1, 11)]].to_numpy()
        assert (np.diff(cdf, axis=1) >= 0).all()
        assert ((0 < cdf) & (cdf < 1)).all()
    for w in ("5d", "10d", "until_trough"):
        assert (out["expanded_" + w + "_q90"] >= out["expanded_" + w + "_q50"]).all()
        assert out["expanded_" + w + "_q50"].between(0, 1).all()
    changed = p.copy()
    changed.loc[changed.date >= "2023-01-01", "io"] *= 1.5
    pd.testing.assert_frame_equal(study.path_forecast(changed), out)
    pd.testing.assert_frame_equal(study.path_forecast(p.iloc[:-78]), out.iloc[:-78])


def test_adverse_excursion_is_based_on_the_next_open_and_cannot_turn_negative():
    f = pd.DataFrame(
        {
            "io": np.r_[130, 100, 80, np.full(30, 100)],
            "ic": np.r_[91, 95, 89, 101, np.full(29, 100)],
        }
    )
    paths = study.adverse_paths(f, [(1, 10, -1), (4, 31, -1)])
    assert paths["5d"][0] == pytest.approx(0.11)
    assert paths["until_trough"][0] == pytest.approx(0.05)
    assert paths["10d"][1] == 0
    assert np.isnan(paths["until_trough"][-30:]).all()


def test_medium_horizon_uses_next_etf_open_and_tracks_persistence():
    price = np.r_[100.0, 100.0, 120.0, 120.0, 100.0, 99.0, 90.0, 110.0]
    opening = np.r_[93.0, 100.0, 114.0, 100.0, 105.0, 100.0, 105.0, 100.0]
    labels = study.horizon_targets(opening, price, 3)
    assert labels[0].tolist() == [1, 1, 0, 1, 0]
    assert labels[1].tolist() == [0, 0, 1, 0, 0]
    assert labels[3].tolist() == [0, 0, 1, 0, 1]
    assert np.isnan(labels[-3:]).all()


def test_etf_forecast_separates_decision_date_open_and_future_closes():
    f = _panel()
    f["stock_open"] = f.io
    f["stock_close"] = f.ic
    f["usdkrw_r20"] = np.sin(np.arange(len(f)) / 8) / 30
    out = study.etf_forecast(f)
    assert out.index.is_unique
    assert out.trend_up63.between(0, 1).all()
    assert out.trend_trough15_cut.nunique() == 1
    f.loc[f.date >= "2023-01-01", "stock_open"] *= 1.2
    f.loc[f.date >= "2023-07-01", "stock_close"] *= 2
    check = study.etf_forecast(f)
    keep = out.date < "2023-07-01"
    pd.testing.assert_frame_equal(out[keep], check[keep])


def test_study_cli_is_private_and_preserves_existing_runs(tmp_path):
    f = _panel()
    f["stock_open"] = f.io
    f["stock_close"] = f.ic
    f["usdkrw_r20"] = 0.0
    source = tmp_path / "prices.csv"
    f.to_csv(source, index=False)
    target = tmp_path / "report"
    args = [str(source), str(target)]
    study.main(args)
    assert {p.name for p in target.iterdir()} == {
        "forecasts.csv",
        "paths.csv",
        "etf.csv",
    }
    with pytest.raises(FileExistsError):
        study.main(args)
