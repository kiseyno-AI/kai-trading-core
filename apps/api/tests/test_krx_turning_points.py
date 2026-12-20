"""Observable market state and dated research forecasts, without a database."""

import numpy as np
import pandas as pd
import pytest

from app.krx_archive import turning_points as tp


def test_extremes_are_only_known_on_confirmation_and_late_peaks_are_not_hits():
    # First leg confirms at 105. Tied highs at 120 use the latest date.
    close = np.array([100, 105, 120, 120, 118, 114, 100, 105, 107, 106, 104, 100, 102])
    track, events = tp.turns(close, horizon=4, lead=2)
    assert events == [(3, 5, 1), (6, 7, -1), (8, 11, 1)]
    assert track.side.tolist() == [0, 1, 1, 1, 1, -1, -1, 1, 1, 1, 1, -1, -1]
    # At day 1, the last tied high is in two days and the drop confirms in four.
    # At day 3, the later high at 8 belongs to a different leg.
    assert track.hit.iloc[1:9].tolist() == [1, 1, 0, 0, 1, 0, 1, 0]
    assert track.hit.iloc[-4:].isna().all()
    assert pd.isna(track.hit.iloc[0])


def _history(end="2023-07-31"):
    from app.krx_archive.sessions import FIRST_DAY, trading_days

    dates = pd.to_datetime(trading_days(FIRST_DAY, pd.Timestamp(end).date()))
    days = np.arange(len(dates))
    return pd.DataFrame({"date": dates, "ic": np.round(100 + 9 * np.sin(days / 11), 2)})


def test_forecast_is_unchanged_by_future_prices_or_unmatured_training_labels():
    frame = _history()
    names = ("distance", "sigma", "age", "acceleration", "fast", "slope", "trend")
    out, ranks = tp.forecast(frame, features=names)
    assert out.date.iloc[0] == pd.Timestamp("2018-01-02")
    assert np.isfinite(out.primary).all()
    assert out.primary_alert.isin([False, True]).all()
    assert set(ranks.size_group) == {"small", "large", "primary"}
    altered = frame.copy()
    altered.loc[altered.date >= "2023-03-01", "ic"] = 135
    next_out, later_ranks = tp.forecast(altered, features=names)
    pd.testing.assert_frame_equal(ranks, later_ranks)
    pd.testing.assert_frame_equal(
        out[out.date < "2023-03-01"], next_out[next_out.date < "2023-03-01"]
    )
    old, _ = tp.forecast(frame[frame.date < "2023-01-01"], features=names)
    pd.testing.assert_frame_equal(old, out[out.date < "2023-01-01"])


def test_previous_december_validation_signals_join_when_their_outcomes_mature():
    frame = _history()
    _, choices = tp.forecast(frame, features=tp.FEATURES[:4])
    # The two legs partition every day between Jan 2016 and the maturity cutoff.
    before = frame[frame.date.dt.year.between(2016, 2022)]
    frozen = choices.loc[choices.year.eq(2023)]
    assert frozen.groupby("side").n.first().sum() == len(before) - 20


def test_two_independent_probabilities_have_fixed_thresholds_and_no_future_dependency():
    frame = _history("2024-01-30")
    frame["k_thrust5"] = np.sin(np.arange(len(frame)) / 7) * 0.3
    outputs = tp.parallel_forecast(frame)
    assert outputs.date.min() == pd.Timestamp("2023-01-02")
    for side in ("peak", "trough"):
        assert outputs[side].between(0.0, 1.0).all()
        assert outputs[side + "_cut"].nunique() == 1
        assert np.diff(np.flatnonzero(outputs[side + "_alert"])).min() >= 5
    truncated = tp.parallel_forecast(frame.iloc[:-65])
    pd.testing.assert_frame_equal(outputs.iloc[:-65], truncated)


def test_cli_writes_only_new_forecasts_and_preserves_the_input(tmp_path):
    data = _history()
    data["k_thrust5"] = np.cos(np.arange(len(data)) / 5)
    panel = tmp_path / "input.csv"
    data.to_csv(panel, index=False)
    initial = panel.read_bytes()
    output = tmp_path / "results"
    args = [str(panel), str(output), "--parallel-only"]
    tp.main(args)
    assert {p.name for p in output.iterdir()} == {"parallel.csv"}
    assert panel.read_bytes() == initial
    assert pd.read_csv(output / "parallel.csv").date.iloc[-1] == "2023-07-31"
    with pytest.raises(FileExistsError):
        tp.main(args)


@pytest.mark.parametrize(
    "defect", ["missing_session", "duplicate", "thrust", "missing_thrust", "zero"]
)
def test_parallel_refuses_broken_market_history(defect):
    frame = _history()
    frame["k_thrust5"] = 0.0
    if defect == "missing_session":
        frame = frame.drop(index=233)
    elif defect == "duplicate":
        frame.loc[101, "date"] = frame.date.iloc[100]
    elif defect == "thrust":
        frame.loc[121, "k_thrust5"] = 25
    elif defect == "missing_thrust":
        frame.loc[121, "k_thrust5"] = np.nan
    else:
        frame.loc[310, "ic"] = 0
    with pytest.raises(ValueError):
        tp.parallel_forecast(frame)


def test_known_label_waits_for_reversal_within_cutoff_and_ignores_next_leg():
    frame = [100, 105, 106, 110, 109, 108, 107, 103, 110, 111, 100, 99, 95, 94]
    state, _ = tp.turns(frame, lead=2, horizon=4)
    assert state.hit.iloc[1] == 0  # peak in time but drop too late
    assert state.hit.iloc[6] == 0  # current rise ends tomorrow at an earlier peak
    assert state.hit.iloc[8] == 1
