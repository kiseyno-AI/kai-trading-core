"""Offline, two-sided KOSPI 200 reversal research. No runtime or broker hooks."""

from __future__ import annotations

import argparse
from itertools import combinations, pairwise
from pathlib import Path

import numpy as np
import pandas as pd

from .sessions import FIRST_DAY, trading_days

SIMPLE = ("distance", "sigma", "age")
FEATURES = SIMPLE + (
    "acceleration",
    "fast",
    "slope",
    "trend",
    "divergence",
    "k_thrust5",
    "k_flow5",
    "k_disp5",
    "k_nhnl60",
    "q_minus_k20",
    "k_above60",
    "vix",
    "usdkrw_r20",
    "us2y_d20",
    "k_adv5",
    "top2_weight",
    "top2_gap20",
)
FREEZE = 2023
WARMUP = 200


def turns(close, *, percent=5, horizon=20, lead=5):
    """Return causal leg state, delayed binary labels and (pivot, confirmation, leg).

    +1 tracks a high before a decline, -1 a low before a rebound. Only the
    first confirmation after a signal can resolve its currently open leg.
    """
    values = np.asarray(close, dtype=float)
    if (
        values.ndim != 1
        or not len(values)
        or not np.isfinite(values).all()
        or (values <= 0).any()
        or not 0 < percent < 100
        or not 1 <= lead < horizon
    ):
        raise ValueError("invalid prices or reversal definition")
    ticks = np.rint(values * 100).astype(np.int64)
    if (
        not np.allclose(values * 100, ticks, rtol=0, atol=1e-6)
        or (ticks <= 0).any()
        or (ticks > 10**12).any()
    ):
        raise ValueError("expected positive KOSPI 200 closes to two decimals")
    n = len(values)
    side = np.zeros(n, dtype=int)
    extreme = np.zeros(n, dtype=int)
    age = np.zeros(n, dtype=int)
    hit = np.zeros(n)
    events = []
    high = low = start = leg = 0
    for i, price in enumerate(ticks):
        if price >= ticks[high]:
            high = i
        if price <= ticks[low]:
            low = i
        if leg >= 0 and 100 * price <= (100 - percent) * ticks[high]:
            new_leg, pivot = -1, high
        elif leg <= 0 and 100 * price >= (100 + percent) * ticks[low]:
            new_leg, pivot = 1, low
        else:
            new_leg, pivot = leg, i
        if new_leg != leg:
            if leg:
                events.append((pivot, i, leg))
                hit[max(start, pivot - lead, i - horizon) : pivot] = 1
            leg = new_leg
            high = low = start = i
        side[i] = leg
        extreme[i] = high if leg == 1 else low
        age[i] = i - start
    hit[side == 0] = np.nan
    hit[-horizon:] = np.nan
    return pd.DataFrame(
        {"side": side, "extreme": extreme, "age": age, "hit": hit}
    ), events


def _design(frame, state, features):
    price = frame.ic
    returns = np.log(price).diff()
    sigma = returns.rolling(20).std()
    scale = sigma.clip(lower=0.001)
    extreme = price.to_numpy()[state.extreme]
    derived = {
        "distance": np.log(price / extreme).abs() / scale,
        "sigma": sigma,
        "age": np.log1p(state.age),
        "acceleration": returns.rolling(5).std()
        / returns.rolling(60).std().clip(lower=0.001),
        "fast": returns.rolling(5).sum() / (scale * np.sqrt(5)),
        "slope": returns.rolling(20).sum() / (scale * np.sqrt(20)),
        "trend": price / price.rolling(200).mean() - 1,
    }
    external = set(features) - set(FEATURES[:7]) - {"divergence"}
    if "divergence" in features:
        external.add("k_size20")
    if external - set(frame):
        raise ValueError("missing required external indicator columns")
    if "divergence" in features:
        derived["divergence"] = price.pct_change(20, fill_method=None) - frame.k_size20
    x = np.column_stack(
        [derived[k] if k in derived else frame[k] for k in features]
    ).astype(float)
    if np.isinf(x).any() or np.isnan(x[WARMUP:]).all(axis=1).any():
        raise ValueError("invalid predictors")
    return x


def _fit(x, y, train, test, limit):
    known = x[train]
    if (
        not len(known)
        or not np.isfinite(y[train]).all()
        or (np.isnan(known).mean(axis=0) > 0.2).any()
    ):
        raise ValueError("insufficient training history")
    scale = np.nanstd(known, axis=0)
    z = (x - np.nanmean(known, axis=0)) / np.where(scale > 1e-10, scale, 1)
    z = np.clip(np.nan_to_num(z), -limit, limit)
    z -= z[train].mean(axis=0)
    avg = y[train].mean()
    gram = z[train].T @ z[train] + 0.15 * len(known) * np.eye(x.shape[1])
    return gram, z[train].T @ (y[train] - avg), z[test], avg


def _score(fit, columns):
    gram, xy, test, avg = fit
    matrix = gram[columns[:, :, None], columns[:, None, :]]
    beta = np.linalg.solve(matrix, xy[columns, None])[..., 0]
    dense = np.zeros((len(columns), len(gram)))
    dense[np.arange(len(columns))[:, None], columns] = beta
    return np.clip(test @ dense.T + avg, 0.01, 0.99)


def _loss(fit, truth, groups):
    losses = []
    for group in groups:
        for start in range(0, len(group), 4096):
            diff = _score(fit, group[start : start + 4096]) - truth[:, None]
            losses.append(np.einsum("ij,ij->j", diff, diff))
    return np.concatenate(losses)


def _ensemble(fit, subsets):
    total = np.zeros(len(fit[2]))
    for size in {len(c) for c in subsets}:
        cols = np.array([c for c in subsets if len(c) == size])
        total += _score(fit, cols).sum(axis=1)
    return total / len(subsets)


def _direction(x, y, mask, years, horizon, features, groups, limit):
    """Use only earlier matured validation predictions to choose and threshold a model."""
    rows, choices = [], []
    all_sets = [tuple(i) for group in groups for i in group]
    sizes = np.array(list(map(len, all_sets)))
    pools = {"small": sizes <= 3, "large": sizes >= 4, "primary": sizes > 0}
    error = np.zeros(len(all_sets))
    history = []
    pending = []
    total = 0
    idx = np.arange(len(x))
    for year in range(2016, min(FREEZE, years[-1]) + 1):
        first = years.searchsorted(year)
        last = years.searchsorted(year + 1) if year < FREEZE else len(x)
        # Keep December predictions in their original fit. Score only rows
        # whose forward window has ended by this refit, including older tails.
        waiting = []
        for old, dates in pending:
            count = int(dates.searchsorted(first - horizon))
            if count:
                mature = old[0], old[1], old[2][:count], old[3]
                history.append(mature)
                error += _loss(mature, y[dates[:count]], groups)
                total += count
            if count < len(dates):
                waiting.append(
                    ((old[0], old[1], old[2][count:], old[3]), dates[count:])
                )
        pending = waiting
        train = mask & (idx + horizon < first)
        evaluate = np.flatnonzero(mask & (idx >= first) & (idx < last))
        fit = _fit(x, y, train, evaluate, limit)
        if year >= 2018 and len(evaluate):
            if not total:
                raise ValueError("no mature validation days")
            row = pd.DataFrame({"base": fit[3]}, index=evaluate)
            models = {"simple": [(0, 1, 2)]}
            for name, pool in pools.items():
                ids = np.flatnonzero(pool)
                best = ids[np.argsort(error[ids], kind="stable")[:24]]
                models[name] = [all_sets[i] for i in best]
                for rank, i in enumerate(best, 1):
                    names = "+".join(features[j] for j in all_sets[i])
                    choices.append((year, name, rank, names, error[i] / total, total))
            for name, selected in models.items():
                row[name] = _ensemble(fit, selected)
                past = np.concatenate([_ensemble(old, selected) for old in history])
                row[name + "_cut"] = np.quantile(past, 0.85)
            rows.append(row)
        if year < FREEZE and len(evaluate):
            pending.append((fit, evaluate))
    if not rows:
        raise ValueError("no evaluation days for direction")
    return pd.concat(rows), pd.DataFrame(
        choices, columns=["year", "size_group", "rank", "features", "brier", "n"]
    )


def _alerts(raw, lead):
    flags = np.zeros(len(raw), dtype=bool)
    next_day = 0
    for i in np.flatnonzero(raw):
        if i >= next_day:
            flags[i] = True
            next_day = i + lead
    return flags


def _panel(panel):
    if (
        not panel.columns.is_unique
        or not {"date", "ic"} <= set(panel)
        or panel.empty
        or not pd.api.types.is_datetime64_any_dtype(panel.date)
    ):
        raise ValueError("expected dated KOSPI 200 panel")
    frame = panel.reset_index(drop=True)
    dates = frame.date
    if (
        dates.isna().any()
        or dates.dt.tz is not None
        or not dates.dt.normalize().equals(dates)
        or dates.iloc[-1].year < 2018
        or list(dates.dt.date) != trading_days(FIRST_DAY, dates.iloc[-1].date())
    ):
        raise ValueError(
            "need consecutive KRX sessions from 2010 through 2018 or later"
        )
    if "k_thrust5" in frame and (frame.k_thrust5.abs() > 1).any():
        raise ValueError("expected change in the fraction above the moving average")
    return frame


def forecast(panel, *, features=FEATURES, percent=5, horizon=20, lead=5, limit=3.0):
    """Score each side separately. Keep all post-2022 features out of fitting."""
    frame = _panel(panel)
    dates = frame.date
    if (
        tuple(features[:3]) != SIMPLE
        or len(features) < 4
        or set(features) - set(FEATURES)
        or len(set(features)) != len(features)
        or not limit > 0
    ):
        raise ValueError("invalid predictors or clipping limit")
    state, _ = turns(frame.ic, percent=percent, horizon=horizon, lead=lead)
    x = _design(frame, state, features)
    years = dates.dt.year.to_numpy()
    groups = [
        np.array(list(combinations(range(len(features)), k)))
        for k in range(1, min(7, len(features)) + 1)
    ]
    predictions, selections = [], []
    for side in (1, -1):
        mask = (np.arange(len(frame)) >= WARMUP) & (state.side.to_numpy() == side)
        row, chosen = _direction(
            x, state.hit.to_numpy(), mask, years, horizon, features, groups, limit
        )
        predictions.append(row.assign(side=side))
        selections.append(chosen.assign(side=side))
    signals = pd.concat(predictions).sort_index()
    if not signals.index.equals(frame.index[years >= 2018]):
        raise ValueError("incomplete leg history")
    signals.insert(0, "date", dates.loc[signals.index])
    signals["missing"] = np.isnan(x[signals.index]).sum(axis=1)
    for model in ("primary", "simple", "small", "large"):
        flags = np.zeros(len(signals), dtype=bool)
        for side in (1, -1):
            flags |= _alerts(
                (signals.side == side) & (signals[model] >= signals[model + "_cut"]),
                lead,
            )
        signals[model + "_alert"] = flags
    return signals.reset_index(drop=True), pd.concat(selections, ignore_index=True)


def _logistic(x, labels, train_end, stop, *, start=25, horizon=20, members=None):
    """Fit only on mature labels and optionally on one historical regime."""
    idx = np.arange(start, train_end - horizon)
    if members is not None:
        idx = idx[members[idx]]
    if not len(idx):
        raise ValueError("no mature training history")
    train, y = x[idx], labels[idx]
    scale = train.std(axis=0)
    z = np.clip(
        (x[:stop] - train.mean(axis=0)) / np.where(scale > 0, scale, 1.0), -3, 3
    )
    design = np.column_stack((np.ones(stop), z))
    known = design[idx]
    penalty = np.diag([0.0] + [0.01] * x.shape[1])
    results = []
    for response in y.T:
        rate = response.mean()
        if not 0 < rate < 1:
            raise ValueError("need both classes before validation")
        beta = np.zeros(design.shape[1])
        beta[0] = np.log(rate / (1 - rate))
        for _ in range(40):
            prob = 1 / (1 + np.exp(-(known @ beta)))
            score = known.T @ (prob - response) / len(known) + penalty @ beta
            fisher = (known.T * (prob * (1 - prob))) @ known / len(known) + penalty
            step = np.linalg.solve(fisher, score)
            # Bound the log-odds move for rare, nearly separable early events.
            # Otherwise the first Newton step can saturate the entire sample.
            step /= max(1.0, np.abs(known @ step).max() / 2.0)
            beta -= step
            if np.linalg.norm(step) < 1e-10:
                break
        else:
            raise ValueError("logistic fit did not converge")
        results.append(1 / (1 + np.exp(-(design[train_end:] @ beta))))
    return np.column_stack(results)


def parallel_features(frame):
    """Close-dated features for both independent directions."""
    r = np.log(frame.ic).diff()
    sigma = r.rolling(20).std()
    floor = frame.ic.rolling(20).min()
    span = frame.ic.rolling(20).max() - floor
    with np.errstate(divide="ignore", invalid="ignore"):
        x = np.column_stack(
            (
                np.log(sigma),
                np.log(r.rolling(5).std() / sigma),
                r / sigma,
                r.rolling(5).sum() / (sigma * np.sqrt(5)),
                (frame.ic - floor) / span,
                frame.k_thrust5,
            )
        )
    if not np.isfinite(x[25:]).all():
        raise ValueError("need complete non-degenerate price and breadth histories")
    return x


def parallel_forecast(panel):
    """Forecast both pivots daily, even when the prior reversal is unconfirmed."""
    frame = _panel(panel)
    years = frame.date.dt.year.to_numpy()
    if years[-1] < FREEZE or "k_thrust5" not in frame:
        raise ValueError("need breadth history and a post-2022 session")
    _, events = turns(frame.ic)
    labels = np.zeros((len(frame), 2))
    for pivot, confirmation, side in events:
        labels[max(0, pivot - 5, confirmation - 20) : pivot, int(side < 0)] = 1
    x = parallel_features(frame)
    cuts = [int(years.searchsorted(year)) for year in range(2016, FREEZE + 1)]
    past = [_logistic(x, labels, a, b) for a, b in pairwise(cuts)]
    thresholds = np.quantile(np.vstack(past), 0.85, axis=0)
    scored = _logistic(x, labels, cuts[-1], len(frame))
    out = frame[["date"]].iloc[cuts[-1] :].reset_index(drop=True)
    for i, name in enumerate(("peak", "trough")):
        out[name] = scored[:, i]
        out[name + "_cut"] = thresholds[i]
        out[name + "_alert"] = _alerts(scored[:, i] >= thresholds[i], 5)
    return out


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("panel", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument(
        "--parallel-only", action="store_true", help="Use only price and breadth inputs"
    )
    args = parser.parse_args(argv)
    if args.output.exists():
        raise FileExistsError(args.output)
    panel = pd.read_csv(args.panel, parse_dates=["date"])
    files = {"parallel": parallel_forecast(panel)}
    if not args.parallel_only:
        files["predictions"], files["ranks"] = forecast(panel)
    args.output.mkdir(mode=0o700)
    for name, rows in files.items():
        rows.to_csv(args.output / f"{name}.csv", index=False)


if __name__ == "__main__":
    main()
