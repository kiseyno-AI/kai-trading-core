"""Compare close-dated reversal signals on a fixed, offline KRX panel."""

from __future__ import annotations

import argparse
from itertools import pairwise
from pathlib import Path

import numpy as np
import pandas as pd

from . import turning_points as tp

EXTRA = (
    "k_turn_breadth20",
    "k_turn_rel20",
    "k_top10_shift20",
    "k_nhnl60",
    "k_hot_nh60",
)
SIDES = ("peak", "trough")
WARMUP = 60


def _features(f):
    needed = {"k_thrust5", "k_above20", *EXTRA}
    if needed - set(f):
        raise ValueError("missing required market breadth or turnover")
    state, events = tp.turns(f.ic)
    x = tp.parallel_features(f)
    sigma = np.exp(x[:, 0])
    gap = np.log(f.ic.to_numpy() / f.ic.to_numpy()[state.extreme])
    phase = np.column_stack((x, state.side, gap / sigma, np.log1p(state.age)))
    expanded = np.column_stack((phase, f[list(EXTRA)], x[:, 4] - f.k_above20))
    if not np.isfinite(expanded[WARMUP:]).all():
        raise ValueError("incomplete inputs after warmup")
    return x, phase, expanded, events


def _outcomes(n, events, lead, window):
    y = np.zeros((n, 2))
    for pivot, confirmed, direction in events:
        y[max(0, pivot - lead, confirmed - window) : pivot, int(direction < 0)] = 1
    y[-window:] = np.nan
    return y


def compare(panel):
    """Freeze the selection thresholds and model coefficients at year-end 2022."""
    f = tp._panel(panel)
    years = f.date.dt.year.to_numpy()
    if years[-1] < tp.FREEZE:
        raise ValueError("need a test period after 2022")
    x, phase, expanded, events = _features(f)
    y = _outcomes(len(f), events, 5, 20)
    cuts = [int(years.searchsorted(yr)) for yr in range(2016, tp.FREEZE + 1)]
    if (
        "top2_weight" not in f
        or not f.top2_weight.between(0, 1, inclusive="neither").all()
    ):
        raise ValueError(
            "expected the positive capitalization share of the two leaders"
        )
    share = f.top2_weight.to_numpy()
    parts = []
    for a, b in pairwise([*cuts, len(f)]):
        fold = f[["date"]].iloc[a:b].copy()
        for name, values, start in (
            ("original", x, 25),
            ("phase", phase, 25),
            ("expanded", expanded, WARMUP),
        ):
            scores = tp._logistic(values, y, a, b, start=start)
            for j, side in enumerate(SIDES):
                fold[name + "_" + side] = scores[:, j]
        # The cut and both experts use the same maturity boundary.
        historical = share[WARMUP : a - 20]
        cut = np.quantile(historical, 0.75)
        high = share > cut
        split = fold[["expanded_peak", "expanded_trough"]].to_numpy(copy=True)
        fallback = np.ones((b - a, 2), dtype=bool)
        for members in (high, ~high):
            known = y[WARMUP : a - 20][members[WARMUP : a - 20]]
            # Limited examples in a subgroup must not disable the other side.
            supported = (known.sum(axis=0) >= 5) & ((1 - known).sum(axis=0) >= 5)
            selected = members[a:b]
            if supported.any() and selected.any():
                estimate = tp._logistic(
                    expanded, y[:, supported], a, b, start=WARMUP, members=members
                )
                split[np.ix_(selected, supported)] = estimate[selected]
                fallback[np.ix_(selected, supported)] = False
        for j, side in enumerate(SIDES):
            fold["fallback_" + side + "_used"] = fallback[:, j]
            fold["split_" + side] = split[:, j]
            fold["blend_" + side] = (split[:, j] + fold["expanded_" + side]) / 2
        fold["concentration_cut"] = cut
        fold["concentrated"] = high[a:b]
        fold["out_of_range"] = share[a:b] > historical.max()
        parts.append(fold)
    validation = pd.concat(parts[:-1])
    out = parts[-1].reset_index(drop=True)
    for key in [k for k in out if k.endswith(("_peak", "_trough"))]:
        out[key + "_cut"] = validation[key].quantile(0.85)
        out[key + "_alert"] = tp._alerts(out[key] >= out[key + "_cut"], 5)
    return out


def adverse_paths(frame, events):
    """Positive peak loss from next open to a close, censored at the panel end."""
    opening = frame.io.to_numpy(dtype=float)
    close = frame.ic.to_numpy(dtype=float)
    if not np.isfinite(opening).all() or (opening <= 0).any():
        raise ValueError("need finite positive opens")
    n = len(frame)
    adverse = np.maximum(
        0,
        1
        - np.lib.stride_tricks.sliding_window_view(close[1:], 10)
        / opening[1 : n - 9, None],
    )
    running = np.maximum.accumulate(adverse, axis=1)
    end_day = np.full(n, 10, dtype=int)
    for pivot, confirmed, side in events:
        if side < 0:
            rows = np.arange(max(0, pivot - 10, confirmed - 30), pivot)
            end_day[rows] = np.minimum(end_day[rows], pivot - rows)
    until = np.full(n, np.nan)
    mature = np.arange(n - 30)
    until[mature] = running[mature, end_day[mature] - 1]
    five = np.full(n, np.nan)
    five[:-5] = np.maximum(
        0,
        1
        - np.lib.stride_tricks.sliding_window_view(close[1:], 5).min(axis=1)
        / opening[1 : n - 4],
    )
    return {
        "5d": five,
        "10d": np.r_[running[:, -1], np.full(10, np.nan)],
        "until_trough": until,
    }


def _neighbors(values, train_end, start):
    train = values[WARMUP:train_end]
    spread = train.std(axis=0)
    z = np.clip(
        (values - train.mean(axis=0)) / np.where(spread > 0, spread, 1.0), -3, 3
    )
    refs = z[WARMUP:train_end]
    # Dropping the query's squared norm leaves each distance ranking unchanged.
    distance = (refs**2).sum(axis=1) - 2 * z[start:] @ refs.T
    return np.argpartition(distance, 149, axis=1)[:, :150]


def path_forecast(panel):
    """Frozen 1..10 session event CDFs plus next-open downside quantiles."""
    frame = tp._panel(panel)
    if "io" not in frame or frame.date.iloc[-1].year < tp.FREEZE:
        raise ValueError("need open prices and a post-2022 test period")
    x, _, expanded, events = _features(frame)
    start = int(frame.date.dt.year.searchsorted(tp.FREEZE))
    end = start - 30
    labels = np.column_stack(
        [_outcomes(len(frame), events, d, 30) for d in range(1, 11)]
    )
    paths = adverse_paths(frame, events)
    sigma = np.exp(x[:, 0])
    scale = sigma[WARMUP:end]
    results = {"date": frame.date.iloc[start:].to_numpy()}
    for name, values in (("original", x), ("expanded", expanded)):
        probabilities = tp._logistic(
            values, labels, start, len(frame), start=WARMUP, horizon=30
        )
        neighbors = _neighbors(values, end, start)
        for j, side in enumerate(SIDES):
            # Rearrangement enforces the ordering of cumulative probabilities.
            cdf = np.sort(probabilities[:, j::2], axis=1)
            for k in range(10):
                results[f"{name}_{side}_{k + 1}"] = cdf[:, k]
                results[f"history_{side}_{k + 1}"] = labels[
                    WARMUP:end, k * 2 + j
                ].mean()
        for key, adverse in paths.items():
            train = adverse[WARMUP:end]
            normalized = train / scale
            for quantile in (0.5, 0.9):
                tag = f"{key}_q{int(100 * quantile)}"
                results["history_" + tag] = np.quantile(train, quantile)
                results["scaled_" + tag] = np.minimum(
                    1.0, np.quantile(normalized, quantile) * sigma[start:]
                )
                local = np.quantile(normalized[neighbors], quantile, axis=1)
                results[name + "_" + tag] = np.minimum(1.0, local * sigma[start:])
    return pd.DataFrame(results)


def horizon_targets(opens, closes, horizon):
    """Endpoint direction, +/-10%, and +/-10% with two thirds of closes on side."""
    n = len(closes)
    y = np.full((n, 5), np.nan)
    if not 1 <= horizon < n or len(opens) != n:
        raise ValueError("invalid forecast horizon")
    paths = np.lib.stride_tricks.sliding_window_view(closes[1:], horizon)
    entry = np.asarray(opens)[1 : len(paths) + 1]
    last = paths[:, -1]
    bull = 10 * last >= 11 * entry
    bear = 10 * last <= 9 * entry
    above = (paths > entry[:, None]).sum(axis=1)
    below = (paths < entry[:, None]).sum(axis=1)
    y[:-horizon] = np.column_stack(
        (
            last > entry,
            bull,
            bear,
            bull & (above * 3 >= horizon * 2),
            bear & (below * 3 >= horizon * 2),
        )
    )
    return y


def _etf_targets(frame):
    for h in (42, 63):
        cols = ["up", "bull", "bear", "sustained_bull", "sustained_bear"]
        yield (
            h,
            [k + str(h) for k in cols],
            horizon_targets(
                frame.stock_open.to_numpy(), frame.stock_close.to_numpy(), h
            ),
        )
    for percent, lead, window in ((5, 5, 20), (10, 10, 63), (15, 10, 63)):
        events = tp.turns(frame.stock_close, percent=percent)[1]
        yield (
            window,
            [k + str(percent) for k in SIDES],
            _outcomes(len(frame), events, lead, window),
        )


def etf_forecast(panel):
    """Separate long ETF trends from advance warnings at the turn itself."""
    frame = tp._panel(panel)
    keys = ["stock_open", "stock_close", "usdkrw_r20"]
    if set(keys) - set(frame) or frame.date.iloc[-1].year < tp.FREEZE:
        raise ValueError("need complete ETF evidence including the test period")
    prices = frame[keys[:2]].to_numpy(float)
    if not np.isfinite(prices).all() or (prices <= 0).any():
        raise ValueError("invalid ETF prices")
    etf = frame.assign(ic=frame.stock_close)
    x, _, expanded, _ = _features(etf)
    logprice = np.log(etf.ic)
    vol = np.exp(x[:, 0])
    trend = np.column_stack(
        (
            x[:, 0],
            logprice.diff(20) / (vol * np.sqrt(20)),
            logprice.diff(63) / (vol * np.sqrt(63)),
            etf.ic / etf.ic.rolling(200).mean() - 1,
            etf.k_above20,
            etf.k_turn_breadth20,
            etf.usdkrw_r20,
        )
    )
    if not np.isfinite(trend[200:]).all():
        raise ValueError("invalid long-trend predictors")
    years = frame.date.dt.year.to_numpy()
    cuts = [int(years.searchsorted(y)) for y in range(2016, tp.FREEZE + 1)]
    results = {"date": frame.date.iloc[cuts[-1] :].to_numpy()}
    matrices = {
        "original": x,
        "trend": trend,
        "domestic": trend[:, :-1],
        "expanded": expanded,
    }
    for horizon, names, labels in _etf_targets(frame):
        for name, inputs in matrices.items():
            folds = []
            for start, stop in pairwise([*cuts, len(frame)]):
                known = labels[200 : start - horizon]
                positives = known.sum(axis=0)
                supported = (positives >= 5) & (len(known) - positives >= 5)
                # Large pivots can be absent in early folds. Use only the
                # historical frequency in those columns, with one prior count.
                scores = np.tile((positives + 1) / (len(known) + 2), (stop - start, 1))
                if supported.any():
                    scores[:, supported] = tp._logistic(
                        inputs,
                        labels[:, supported],
                        start,
                        stop,
                        start=200,
                        horizon=horizon,
                    )
                folds.append(scores)
            cuts85 = np.quantile(np.vstack(folds[:-1]), 0.85, axis=0)
            for j, event in enumerate(names):
                results["history_" + event] = known[:, j].mean()
                results[name + "_" + event] = folds[-1][:, j]
                results[name + "_" + event + "_cut"] = cuts85[j]
    return pd.DataFrame(results)


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("panel", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args(argv)
    if args.output.exists():
        raise FileExistsError(args.output)
    panel = pd.read_csv(args.panel, parse_dates=["date"])
    files = {
        "forecasts": compare(panel),
        "paths": path_forecast(panel),
        "etf": etf_forecast(panel),
    }
    args.output.mkdir(mode=0o700)
    for name, result in files.items():
        result.to_csv(args.output / f"{name}.csv", index=False)


if __name__ == "__main__":
    main()
