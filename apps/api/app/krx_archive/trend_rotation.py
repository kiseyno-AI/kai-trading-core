"""Close-time ETF trend research. No broker connections or portfolio changes."""

import numpy as np
import pandas as pd

from . import turning_points as tp


def _prices(series):
    if not np.isfinite(series).all() or (series <= 0).any():
        raise ValueError("expected finite positive ETF prices")
    return series


def price_state(close):
    """+1 or -1 when the five-session move and 20-session average agree."""
    gap = _prices(close) - close.rolling(20).mean()
    move = close.diff(5)
    return pd.Series(
        np.where((gap > 0) & (move > 0), 1, np.where((gap < 0) & (move < 0), -1, 0)),
        index=close.index,
    )


def recent_turns(close, horizon):
    """Training labels for a sustainable rally/fall starting 1..10 sessions ago.

    Use only after the entire forward window matures. Tied extrema use
    their last occurrence. A pivot itself never counts as a detection.
    """
    if horizon not in (42, 63) or len(close) < horizon + 21:
        raise ValueError("need history before and after the pivot")
    windows = np.lib.stride_tricks.sliding_window_view(
        _prices(close).to_numpy(dtype=float), horizon + 21
    )
    spot = windows[:, 20:21]
    outcome = np.zeros((len(close), 2))
    for j, direction in enumerate((1, -1)):
        delta = (windows - spot) * direction
        after = delta[:, 21:]
        event = (
            (delta[:, :20] >= 0).all(1)
            & (after[:, :20] > 0).all(1)
            & (10 * after[:, -1] >= spot[:, 0])
            & (3 * (after > 0).sum(1) >= 2 * horizon)
        )
        for day in np.flatnonzero(event) + 20:
            outcome[day + 1 : day + 11, j] = 1
    outcome[-horizon:] = np.nan
    return outcome


def _groups(f):
    groups = f[["large_above20", "mid_above20", "small_above20"]]
    if not groups.iloc[20:].apply(lambda s: s.between(0, 1)).all().all():
        raise ValueError("expected complete size-group participation")
    return groups


def confirmed_state(frame):
    """Require a majority in two capitalization buckets."""
    state = price_state(frame.stock_close)
    groups = _groups(frame)
    agrees = ((state == 1) & ((groups > 0.5).sum(axis=1) >= 2)) | (
        (state == -1) & ((groups < 0.5).sum(axis=1) >= 2)
    )
    return state.where(agrees, 0)


def _design(f, with_breadth):
    close = _prices(f.stock_close)
    original = tp.parallel_features(f.assign(ic=close))
    log = np.log(close)
    vol = np.exp(original[:, 0])
    price = np.column_stack(
        [
            original[:, 0],
            log.diff(20) / (vol * np.sqrt(20)),
            log.diff(63) / (vol * np.sqrt(63)),
            close / close.rolling(200).mean() - 1,
        ]
    )
    inputs = {"original": original, "price": price}
    if with_breadth:
        if not f.k_nhnl60.iloc[60:].between(-1, 1).all():
            raise ValueError("invalid new high/low breadth")
        inputs["internal"] = np.column_stack(
            [price, f.k_thrust5, f.k_nhnl60, _groups(f).min(axis=1)]
        )
    return inputs


def _fit(dates, inputs, targets):
    """Annual expanding validation, then one frozen test fit."""
    years = dates.dt.year.to_numpy()
    if years[-1] < tp.FREEZE:
        raise ValueError("need post-2022 test data")
    cuts = years.searchsorted(np.arange(2016, tp.FREEZE + 1))
    output = {"date": dates.iloc[cuts[0] :].to_numpy()}
    for name, x in inputs.items():
        if not np.isfinite(x[200:]).all():
            raise ValueError("incomplete predictor history")
        for h, names, y in targets:
            forecasts = []
            for start, stop in zip(cuts, [*cuts[1:], len(dates)], strict=True):
                known = y[200 : start - h]
                count = known.sum(axis=0)
                supported = (count >= 5) & (len(known) - count >= 5)
                score = np.tile((count + 1) / (len(known) + 2), (stop - start, 1))
                if supported.any():
                    score[:, supported] = tp._logistic(
                        x, y[:, supported], start, stop, start=200, horizon=h
                    )
                forecasts.append(score)
            for label, values in zip(names, np.vstack(forecasts).T, strict=True):
                output[f"{name}_{label}{h}"] = values
    return pd.DataFrame(output)


def detect(panel, *, with_breadth=False):
    """Return causal scores for recent (already started) trends."""
    f = tp._panel(panel)
    targets = [(h, ("rally", "fall"), recent_turns(f.stock_close, h)) for h in (42, 63)]
    result = _fit(f.date, _design(f, with_breadth), targets)
    result["state"] = price_state(f.stock_close).tail(len(result)).to_numpy()
    if with_breadth:
        result["confirmed"] = confirmed_state(f).tail(len(result)).to_numpy()
    return result


def continuation(panel):
    """Forecast next-open leadership and sustained moves at two horizons."""
    from .reversal_study import horizon_targets

    f = tp._panel(panel)
    inputs = _design(f, True)
    for col in ("k_above20", "k_turn_breadth20"):
        if not f[col].iloc[200:].between(0, 1).all():
            raise ValueError("invalid participation share")
    inputs["trend"] = np.column_stack(
        [inputs["price"], f.k_above20, f.k_turn_breadth20, f.usdkrw_r20]
    )
    stock = _prices(f.stock_close)
    bond = _prices(f.bond_close)
    entry = _prices(f.stock_open).shift(-1)
    safe_entry = _prices(f.bond_open).shift(-1)
    targets = []
    for h in (42, 63):
        y = horizon_targets(f.stock_open.to_numpy(), stock.to_numpy(), h)
        win = (stock.shift(-h) * safe_entry > bond.shift(-h) * entry).astype(float)
        win.iloc[-h:] = np.nan
        targets.append(
            (
                h,
                ("up", "sustained_bull", "sustained_bear", "win"),
                np.column_stack((y[:, [0, 3, 4]], win)),
            )
        )
    return _fit(f.date, inputs, targets)


def defense(close):
    """Latch a defensive state at an 8% drawdown until trend recovery."""
    hit = _prices(close) <= 0.92 * close.rolling(20).max()
    recover = price_state(close) > 0
    return (
        pd.Series(
            np.select([hit, recover], [1.0, 0.0], default=np.nan), index=close.index
        )
        .ffill()
        .fillna(0)
        .astype(bool)
    )


def targets(panel):
    """Frozen research menu of equity fractions. Earliest fill is the next open."""
    f = tp._panel(panel)
    scores = continuation(f)
    n = len(scores)
    close = f.stock_close
    modes = {
        "state": price_state(close).to_numpy()[-n:],
        "confirmed": confirmed_state(f).to_numpy()[-n:],
        "slow": np.sign(close - close.rolling(200).mean()).to_numpy()[-n:],
    }
    for model in ("price", "original", "trend", "internal"):
        mean = (scores[f"{model}_win42"] + scores[f"{model}_win63"]) / 2
        modes[model] = np.select([mean >= 0.55, mean <= 0.45], [1, -1], default=0)
    risk = defense(close).to_numpy()[-n:]
    volatility = np.log(close).diff().rolling(20).std().to_numpy()[-n:] * np.sqrt(252)
    cap = np.minimum(1.0, 0.15 / np.maximum(volatility, 0.001))
    result = {"date": scores.date}
    for tier, bull, bear in (("moderate", 0.9, 0.2), ("full", 1.0, 0.0)):
        weights = {
            name: np.select([state > 0, state < 0], [bull, bear], default=0.6)
            for name, state in modes.items()
        }
        weights["mix"] = (weights["confirmed"] + weights["internal"]) / 2
        for rule, w in weights.items():
            key = f"{rule}_{tier}"
            guarded = np.where(risk, bear, w)
            result[key] = w
            result[key + "_guard"] = guarded
            result[key + "_cap"] = np.minimum(w, cap)
            result[key + "_both"] = np.minimum(guarded, cap)
    return pd.DataFrame(result)
