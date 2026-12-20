"""End-of-day KOSPI 200 probability research. No broker, database, or scheduler."""

from __future__ import annotations

import argparse
from itertools import combinations
from pathlib import Path

import numpy as np
import pandas as pd

from .sessions import FIRST_DAY, trading_days

HORIZONS = {5: .03, 20: .05, 60: .10}
EVENTS = ("up", "risk", "rally")


def outcomes(opens: np.ndarray, closes: np.ndarray, horizon: int, move: float) -> np.ndarray:
    """Gain at expiry and two nonexclusive barriers relative to next open."""
    result = np.full((len(opens), 3), np.nan)
    if len(opens) > horizon:
        paths = np.lib.stride_tricks.sliding_window_view(closes[1:], horizon)
        entry = opens[1:len(paths) + 1]
        result[:-horizon] = np.column_stack((
            paths[:, -1] > entry,
            paths.min(axis=1) <= np.nextafter(entry * (1 - move), np.inf),
            paths.max(axis=1) >= np.nextafter(entry * (1 + move), -np.inf),
        ))
    return result


PRICE = ("r1", "r5", "r20", "r60", "r120", "ma20", "ma60", "ma200",
         "vol5", "vol20", "vol60", "shock", "down20", "dd60", "gap5")
INTERNAL = ("k_adv1", "k_adv5", "k_adv20", "k_above20", "k_above60", "k_nhnl60",
            "k_thrust5", "k_flow1", "k_flow5", "k_disp5", "k_size5", "k_size20",
            "q_minus_k20", "q_above20")
MACRO = ("usdkrw_r5", "usdkrw_r20", "usdkrw_r60", "vix", "vix_r5", "vix_r20",
         "wti_r20", "us2y_d20", "us10y_d20", "us_curve", "us_curve_d20",
         "fedfunds_d20", "cpi_yoy", "unemployment")


def _validate(frame: pd.DataFrame) -> None:
    if not {"date", "io", "ic"}.issubset(frame) or not frame.columns.is_unique:
        raise ValueError("expected unique columns including date, io and ic")
    dates = frame.date
    if (not pd.api.types.is_datetime64_any_dtype(dates) or dates.empty
            or not dates.is_monotonic_increasing or not dates.is_unique
            or not dates.dt.normalize().equals(dates) or (dates.dt.dayofweek > 4).any()):
        raise ValueError("expected ordered, unique trading dates")
    last = dates.iloc[-1].date()
    if last.year < 2018 or list(dates.dt.date) != trading_days(FIRST_DAY, last):
        raise ValueError("need consecutive KRX sessions from 2010 through the forecast date")
    prices = frame[["io", "ic"]].to_numpy(dtype=float)
    if not np.isfinite(prices).all() or (prices <= 0).any():
        raise ValueError("index opens and closes must be finite and positive")


def _inputs(frame, columns):
    close = frame.ic
    daily = close.pct_change(fill_method=None)
    gap = frame.io / close.shift() - 1
    values = {f"r{d}": close.pct_change(d, fill_method=None) for d in (1, 5, 20, 60, 120)}
    values.update({f"ma{d}": close / close.rolling(d).mean() - 1 for d in (20, 60, 200)})
    values.update({f"vol{d}": daily.rolling(d).std() for d in (5, 20, 60)})
    values.update(shock=values["vol5"] / values["vol60"].replace(0, np.nan),
                  down20=daily.clip(upper=0).pow(2).rolling(20).mean().pow(.5),
                  dd60=close / close.rolling(60).max() - 1, gap5=gap.rolling(5).mean())
    return np.column_stack([values[k] if k in values else frame[k] for k in columns]).astype(float)


def _predict(x, y, train_end, start, stop, groups):
    """Solve the small ridge systems from a single cross-product per fold."""
    train = x[:train_end]
    if (np.isfinite(train).mean(axis=0) < .80).any():
        raise ValueError("insufficient predictor coverage in training history")
    center = np.nanmean(train, axis=0)
    scale = np.nanstd(train, axis=0)
    z = np.clip((x[:stop] - center) / np.where(scale > 0, scale, 1), -3, 3)
    z = np.nan_to_num(z)
    z -= z[:train_end].mean(axis=0)
    base = y[:train_end].mean(axis=0)
    gram = z[:train_end].T @ z[:train_end] + .15 * train_end * np.eye(x.shape[1])
    xy = z[:train_end].T @ (y[:train_end] - base)
    predictions = np.empty((stop - start, sum(map(len, groups)), len(EVENTS)))
    offset = 0
    for group in groups:
        betas = np.linalg.solve(gram[group[:, :, None], group[:, None, :]], xy[group])
        target = predictions[:, offset:offset + len(group)]
        target[:] = np.einsum("tnk,nke->tne", z[start:stop, group], betas)
        offset += len(group)
    predictions += base
    return np.clip(predictions, .01, .99, out=predictions), base


def _walk(x, y, years, horizon, columns, groups, names, selected, output):
    """Rank using prior out-of-fold errors only after each path is complete."""
    error = np.zeros((len(names), len(EVENTS)))
    count = 0
    previous = None
    fields = {}
    for year in range(2015, int(years[-1]) + 1):
        start, stop = years.searchsorted([year, year + 1])
        end = start - horizon
        tail = None
        if previous is not None:
            # A signal at i matures at i + horizon, strictly before this refit.
            first, prior = previous
            truth = y[first:end]
            residual = prior[:len(truth)] - truth[:, None, :]
            error += np.einsum("tne,tne->ne", residual, residual)
            count += len(truth)
            tail = prior[len(truth):].copy()
            del residual, prior
        forecasts, base = _predict(x, y, end, start, stop, groups)
        if year >= 2018:
            for j, event in enumerate(EVENTS):
                key = f"{event}{horizon}"
                best = np.argsort(error[:, j], kind="stable")[:12]
                for rank, i in enumerate(best, start=1):
                    selected.append((year, key, rank, names[i], count, error[i, j] / count))
                values = {key: forecasts[:, best, j].mean(axis=1), "base_" + key: base[j]}
                for single in ("vol20", "ma200"):
                    values[single + "_" + key] = forecasts[:, columns.index(single), j]
                for k, v in values.items():
                    fields.setdefault(k, np.full(len(years), np.nan))[start:stop] = v
        if tail is None:
            previous = (start, forecasts)
        else:
            previous = (end, np.concatenate((tail, forecasts)))
    output.update(fields)


def forecast(frame: pd.DataFrame, columns=PRICE + INTERNAL + MACRO):
    """Return close-dated forecasts and the exact combinations chosen at each refit."""
    _validate(frame)
    if (not 3 <= len(columns) <= 50 or len(set(columns)) != len(columns)
            or not {"ma200", "vol20"}.issubset(columns)):
        raise ValueError("expected 3 to 50 distinct features including ma200 and vol20")
    if set(columns).difference(PRICE).difference(frame.columns):
        raise ValueError("missing expected indicator columns")
    years = frame.date.dt.year.to_numpy()
    x = _inputs(frame, columns)
    external = list(set(columns).difference(PRICE))
    if external and frame.loc[years >= 2015, external].isna().all(axis=1).any():
        raise ValueError("all external indicators missing for a forecast session")
    if np.isinf(x).any():
        raise ValueError("infinite predictor value")
    groups = [np.array(list(combinations(range(len(columns)), k))) for k in range(1, 4)]
    names = ["+".join(columns[i] for i in item) for group in groups for item in group]
    selected: list[tuple[int, str, int, str, int, float]] = []
    output: dict[str, np.ndarray] = {}
    for horizon, move in HORIZONS.items():
        y = outcomes(frame.io.to_numpy(), frame.ic.to_numpy(), horizon, move)
        _walk(x, y, years, horizon, columns, groups, names, selected, output)
    signals = frame[["date", "io", "ic"]].assign(**output)
    return signals, pd.DataFrame(selected, columns=["year", "event", "rank", "features",
                                                   "n_validation", "brier"])


def volatility(frame: pd.DataFrame, windows=(5, 20, 60)) -> pd.DataFrame:
    """20-session RMS forecast and rescaled historical path probabilities."""
    _validate(frame)
    if not windows or any(w < 1 or w > 252 for w in windows):
        raise ValueError("invalid lookback")
    dates = frame.date
    years = dates.dt.year.to_numpy()
    close = np.log(frame.ic)
    squared = close.diff().pow(2)
    trailing = np.column_stack([np.sqrt(252 * squared.rolling(d).mean()) for d in windows])
    horizon = 20
    paths = np.lib.stride_tricks.sliding_window_view(close.to_numpy()[1:], horizon)
    paths = paths - np.log(frame.io.to_numpy()[1:len(paths) + 1, None])
    realized = np.sqrt(252 * np.square(np.diff(paths, axis=1, prepend=0)).mean(1))
    columns = ["forecast_vol20", "high_vol20", "path_risk20", "path_rally20"]
    results = pd.DataFrame(np.nan, index=frame.index, columns=columns)
    for year in range(2018, int(years[-1]) + 1):
        start, stop = years.searchsorted([year, year + 1])
        end = start - horizon
        begin = max(windows)
        if (trailing[begin:stop] <= 0).any() or (realized[begin:end] <= 0).any():
            raise ValueError("zero volatility in research history")
        features = np.column_stack([np.ones(stop - begin), np.log(trailing[begin:stop])])
        design = features[:end - begin]
        beta = np.linalg.lstsq(design, np.log(realized[begin:end]), rcond=None)[0]
        # Scale by the fitted log model, including retransformation bias in the mean.
        prior = np.exp(design @ beta)
        current = np.exp(features[start - begin:] @ beta)
        scenarios = current[:, None] / prior
        past = paths[begin:end]
        results.iloc[start:stop] = np.column_stack((
            current * (realized[begin:end] / prior).mean(),
            (scenarios * realized[begin:end] > .20).mean(axis=1),
            (scenarios * past.min(axis=1) <= np.log(.95)).mean(axis=1),
            (scenarios * past.max(axis=1) >= np.log(1.05)).mean(axis=1),
        ))
    return results


def relative_strength(frame: pd.DataFrame) -> pd.DataFrame:
    """Exploratory probability of a 20-session stock ETF win over a bond ETF."""
    _validate(frame)
    prices = ["stock_open", "stock_close", "bond_open", "bond_close", "vix"]
    if not set(prices).issubset(frame):
        raise ValueError("expected aligned stock and bond prices and as-of VIX")
    data = frame[prices].to_numpy(dtype=float)
    if not np.isfinite(data).all() or (data <= 0).any():
        raise ValueError("pair prices and VIX must be positive, finite and complete")
    so, sc, bo, bc, vix = data.T
    horizon = 20
    y = outcomes(so / bo, sc / bc, horizon, .05)
    years = frame.date.dt.year.to_numpy()
    result = pd.DataFrame(np.nan, index=frame.index,
                          columns=["stock_win20", "base_stock_win20", "vix_rank"])
    for year in range(2018, int(years[-1]) + 1):
        start, stop = years.searchsorted([year, year + 1])
        forecasts, base = _predict(vix[:, None], y, start - horizon, start, stop,
                                   [np.array([[0]])])
        ranks = np.searchsorted(np.sort(vix[:start]), vix[start:stop], side="right") / start
        result.iloc[start:stop] = np.column_stack((
            forecasts[:, 0, 0], np.full(stop - start, base[0]), ranks,
        ))
    return result


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("panel", type=Path, help="Private daily as-of CSV")
    parser.add_argument("output", type=Path, help="New private research directory")
    parser.add_argument("--index-only", action="store_true", help="Limit predictors to index history")
    parser.add_argument("--pair", action="store_true", help="Also estimate stock vs bond returns")
    args = parser.parse_args(argv)
    if args.index_only and args.pair:
        parser.error("--pair requires VIX and ETF data")
    if args.output.exists():
        raise FileExistsError(args.output)
    data = pd.read_csv(args.panel, parse_dates=["date"])
    external = () if args.index_only else INTERNAL + MACRO
    signals, selections = forecast(data, PRICE + external)
    signals = pd.concat([signals, volatility(data)], axis=1)
    signals["missing_inputs"] = data[list(external)].isna().sum(axis=1)
    if args.pair:
        signals = pd.concat([signals, relative_strength(data)], axis=1)
    args.output.mkdir(mode=0o700)
    signals.to_csv(args.output / "signals.csv", index=False)
    selections.to_csv(args.output / "selections.csv", index=False)


if __name__ == "__main__":
    main()
