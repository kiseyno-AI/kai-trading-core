import numpy as np
import pandas as pd
import pytest

from app.krx_archive import regime_forecast as model


def test_future_path_starts_at_next_open_and_both_barriers_can_hit():
    opens = np.array([200, 100, 80, 60], dtype=float)
    closes = np.array([200, 95, 105, 60], dtype=float)
    y = model.outcomes(opens, closes, 2, .05)
    np.testing.assert_equal(y[0], [1, 1, 1])
    np.testing.assert_equal(y[1], [0, 1, 1])
    assert np.isnan(y[2:]).all()


def history():
    from app.krx_archive.sessions import FIRST_DAY, trading_days
    days = pd.to_datetime(trading_days(FIRST_DAY, pd.Timestamp("2019-03-12").date()))
    rng = np.random.default_rng(333)
    price = 300 * np.exp(rng.normal(.0002, .011, len(days)).cumsum())
    return pd.DataFrame({"date": days, "io": price * 1.001, "ic": price,
                         "adv": rng.random(len(days))})


def test_forecasts_unchanged_by_future_prices_and_future_features():
    data = history()
    first = data.iloc[:-110]
    early, selected = model.forecast(first, ("ma200", "vol20", "adv"))
    data.loc[len(first):, ["ic", "adv"]] *= 1.5
    full, _ = model.forecast(data, ("ma200", "vol20", "adv"))
    pd.testing.assert_frame_equal(early, full.iloc[:len(first)], atol=1e-12)
    assert early.loc[early.date.dt.year < 2018, "risk20"].isna().all()
    assert early.iloc[-1].risk20 >= 0
    assert len(selected.query("year==2018 and event=='up20'")) == 7
    assert not selected.duplicated(["year", "event", "features"]).any()


def test_volatility_uses_next_open_and_past_residuals_only():
    data = history()
    expected = model.volatility(data.iloc[:-100])
    data.loc[len(data)-100:, "ic"] *= 2
    full = model.volatility(data)
    pd.testing.assert_frame_equal(full.iloc[:-100], expected, atol=1e-12)
    assert expected["forecast_vol20"].iloc[-1] > 0
    assert expected.loc[data.date[:len(expected)].dt.year >= 2018, "high_vol20"].between(0, 1).all()
    flat = history()
    flat[["io", "ic"]] = 100.
    with pytest.raises(ValueError):
        model.volatility(flat)


@pytest.mark.parametrize("fault", ["reordered", "duplicate", "nonpositive", "short", "missing", "sparse"])
def test_broken_history_is_not_a_signal(fault):
    data = history()
    if fault == "reordered":
        data = data.iloc[::-1]
    elif fault == "duplicate":
        data.loc[1, "date"] = data.date.iloc[0]
    elif fault == "nonpositive":
        data.loc[100, "io"] = 0
    elif fault == "short":
        data = data.iloc[-500:]
    elif fault == "missing":
        data.loc[1500, "ic"] = np.nan
    else:
        data.loc[:1200, "adv"] = np.nan
    with pytest.raises(ValueError):
        model.forecast(data, ("ma200", "vol20", "adv"))


def test_training_excludes_all_paths_not_finished_by_the_refit_date():
    data = history()
    start = data.date.searchsorted(pd.Timestamp("2018-01-01"))
    original, ranks = model.forecast(data, ("ma200", "vol20", "adv"))
    y = model.outcomes(data.io.to_numpy(), data.ic.to_numpy(), 20, .05)
    assert original.iloc[start].base_risk20 == pytest.approx(y[:start-20, 1].mean())
    data.loc[start:, "io"] *= .8
    other, altered = model.forecast(data, ("ma200", "vol20", "adv"))
    pd.testing.assert_frame_equal(ranks[ranks.year == 2018], altered[altered.year == 2018])
    assert original.iloc[start].risk20 == other.iloc[start].risk20


def test_cli_writes_only_new_research_outputs(tmp_path):
    source = tmp_path / "history.csv"
    output = tmp_path / "run"
    data = history()
    for name in model.MACRO + model.INTERNAL:
        data[name] = data.adv
    data.to_csv(source, index=False)
    model.main([str(source), str(output)])
    result = pd.read_csv(output / "signals.csv")
    assert result.iloc[-1].date == "2019-03-12"
    assert np.isfinite(result.iloc[-1].high_vol20)
    assert pd.read_csv(output / "selections.csv").year.min() == 2018
    with pytest.raises(FileExistsError):
        model.main([str(source), str(output)])


def test_missing_exchange_session_or_entire_predictor_row_cannot_shift_the_forecast():
    data = history()
    with pytest.raises(ValueError):
        model.volatility(data.drop(index=2000))
    data.loc[2000, "adv"] = np.nan
    with pytest.raises(ValueError):
        model.forecast(data, ("ma200", "vol20", "adv"))


def test_decimal_prices_touch_inclusive_barriers():
    prices = np.array([12., 12., 11.])
    result = model.outcomes(prices, np.array([12., 11.40, 12.10]), 1, .05)
    assert result[0, 1] == 1
    result = model.outcomes(prices, np.array([12., 11.40, 12.10]), 1, .10)
    assert result[1, 2] == 1


def test_index_only_run_does_not_need_or_ingest_macro_features(tmp_path):
    data = history().drop(columns="adv")
    source = tmp_path / "index.csv"
    data.to_csv(source, index=False)
    output = tmp_path / "prices"
    model.main([str(source), str(output), "--index-only"])
    signals = pd.read_csv(output / "signals.csv")
    assert signals.iloc[-1].missing_inputs == 0
    np.testing.assert_allclose(signals.high_vol20, model.volatility(data).high_vol20)
    assert np.isfinite(signals.risk20.iloc[-1])


def test_relative_signal_learns_only_completed_stock_vs_bond_windows():
    frame = history()
    frame["stock_open"] = frame.io
    frame["stock_close"] = frame.ic
    frame["bond_open"] = frame["bond_close"] = 100.
    frame["vix"] = 10 + frame.adv * 20
    cut = frame.date.searchsorted(pd.Timestamp("2018-01-01"))
    x = model.relative_strength(frame)
    actual = (frame.ic.shift(-20) > frame.io.shift(-1)).iloc[:cut-20].mean()
    assert x.iloc[cut].base_stock_win20 == pytest.approx(actual)
    assert x.iloc[cut].vix_rank == pytest.approx((frame.vix.iloc[:cut] <= frame.vix.iloc[cut]).mean())
    frame.loc[cut:, "bond_close"] *= 1.1
    changed = model.relative_strength(frame)
    pd.testing.assert_frame_equal(x.iloc[:cut+1], changed.iloc[:cut+1])
    frame.loc[cut, "vix"] = np.nan
    with pytest.raises(ValueError):
        model.relative_strength(frame)
