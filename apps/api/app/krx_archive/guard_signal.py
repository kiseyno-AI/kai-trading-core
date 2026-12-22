"""Close-time paper targets from fixed pre-2023 fits and a prior-month risk flag."""

import numpy as np
import pandas as pd

from .sessions import xkrx


def _monthly(index):
    # The last row belongs to the signal month, even on its final session.
    months = index.groupby(index.index.str[:7]).tail(1).iloc[-27:-1]
    if len(months) != 26:
        raise ValueError("need 26 prior month ends")
    reference = months.index[-1]
    prices = index.loc[:reference]
    average = float(prices.tail(126).mean())
    volatility = float(np.log(prices.tail(21)).diff().std() * np.sqrt(252))
    returns = months.pct_change().dropna().to_numpy()
    if any(np.ptp(v) == 0 for v in (returns[:-1], returns[1:])):
        raise ValueError("undefined monthly autocorrelation")
    correlation = float(np.corrcoef(returns[1:], returns[:-1])[0, 1])
    close = float(prices.iloc[-1])
    return {
        "reference_day": reference,
        "index_close": close,
        "ma126": average,
        "vol20": volatility,
        "corr24": correlation,
        "guard": close < average and (volatility > 0.20 or correlation > 0),
    }


def _score(model, *columns):
    features = np.column_stack(columns)
    mean, scale, beta = (np.asarray(model[key], dtype=float) for key in ("mean", "scale", "beta"))
    n = features.shape[1]
    if (
        mean.shape != (n,)
        or scale.shape != (n,)
        or beta.shape != (n + 1,)
        or not np.isfinite(np.r_[mean, scale, beta]).all()
        or not (scale > 0).all()
        or not np.isfinite(features).all()
    ):
        raise ValueError("invalid frozen model inputs")
    z = np.clip((features - mean) / scale, -3, 3)
    return 1 / (1 + np.exp(-(beta[0] + z @ beta[1:])))


def _rank(series):
    # Percentile against 126 preceding sessions, with average ranks for ties.
    return (series.rolling(127).rank() - 1) / 126


def _cap(prices, breadth):
    # Reconstruct both latches from the immutable, untrimmed history.
    average = prices.rolling(200).mean()
    enter = (prices < 0.98 * average) & (breadth < 0.5)
    exit_ = prices > 1.02 * average
    defense = enter.astype(float).where(enter | exit_).ffill().eq(1)
    if not defense.iloc[-1]:
        return 1.0
    past = prices.shift().rolling(20)
    raise_cap = (prices > past.max()) & (breadth > 0.5)
    reset = ~defense | (prices < past.min())
    relief = (raise_cap & ~reset).astype(float).where(raise_cap | reset).ffill()
    return 0.5 if relief.iloc[-1] == 1 else 0.25


def _broad(f, models, sigma):
    prices = f.stock_close
    # Six consecutive elevated readings reduce the target a second time.
    risk = _score(
        models["risk"],
        prices.pct_change(5).tail(258),
        prices.pct_change(60).tail(258),
        _rank(sigma).tail(258),
        _rank(f.k_above20).tail(258),
        _rank(f.k_above60).tail(258),
        _rank(f.k_nhnl60).tail(258),
    )
    cutoff = np.quantile(np.lib.stride_tricks.sliding_window_view(risk[:-1], 252), 0.75, axis=1)
    hot = risk[-6:] >= cutoff
    discount = 0.5 if hot.all() else 0.75 if hot[-1] else 1.0

    close = prices.iloc[-1]
    groups = f[["large_above20", "mid_above20", "small_above20"]].iloc[-1]
    rising = close > prices.tail(20).mean() and close > prices.iloc[-6] and (groups > 0.5).sum() >= 2
    vol = sigma.iloc[-1]
    if vol <= 0:
        raise ValueError("degenerate stock volatility")
    log = np.log(prices)
    features = (
        np.log(vol),
        (log.iloc[-1] - log.iloc[-21]) / (vol * np.sqrt(20)),
        (log.iloc[-1] - log.iloc[-64]) / (vol * np.sqrt(63)),
        close / prices.tail(200).mean() - 1,
    )
    bull = np.mean([_score(models[key], *features) for key in ("bull42", "bull63")])
    budget = 0.18 if rising and bull >= 0.25 else 0.15
    target = min(1.0, budget / (vol * np.sqrt(252))) * discount
    return float(min(_cap(prices, f.k_above20), target))


def _timing(f, model, sigma):
    close = np.log(f.stock_close / f.bond_close)
    opening = np.log(f.stock_open / f.bond_open)
    day, night = close - opening, opening - close.shift()
    last = f.iloc[-1]
    prob = _score(
        model,
        day.tail(5).sum(),
        night.tail(5).sum(),
        day.tail(20).sum(),
        night.tail(20).sum(),
        _rank(sigma).iloc[-1],
        f.oc_adv.tail(5).mean(),
        last.oc_up_value - last.oc_adv,
        last.oc_clv,
        last.k_above20,
        last.k_above20 - f.k_above20.iloc[-6],
        _rank(f.top2_weight).iloc[-1],
    )
    if not 0 < model["rate"] < 1:
        raise ValueError("invalid timing prior")
    return float(prob[0] - model["rate"])


def signal(history, models) -> dict:
    """Compute today's baseline and execution timing without retraining or seeing tomorrow."""
    if not history:
        raise ValueError("empty market history")
    f = pd.DataFrame(history).set_index("date")
    if not f.index.equals(xkrx().sessions_in_range(f.index[0], f.index[-1]).strftime("%Y-%m-%d")):
        raise ValueError("noncontiguous session history")
    prices = f[["ic", "stock_open", "stock_close", "bond_open", "bond_close"]]
    shares = f[["k_above20", "k_above60", "large_above20", "mid_above20", "small_above20", "top2_weight"]]
    timing = f[["oc_adv", "oc_up_value", "oc_clv"]].tail(5)
    if (
        not ((timing >= 0) & (timing <= 1)).all().all()
        or not np.isfinite(prices).all().all()
        or not (prices > 0).all().all()
        or not ((shares >= 0) & (shares <= 1)).all().all()
        or not f.k_nhnl60.between(-1, 1).all()
    ):
        raise ValueError("invalid market inputs")
    plan = _monthly(f.ic)
    sigma = np.log(f.stock_close).diff().rolling(20).std()
    return dict(plan, broad=_broad(f, models, sigma), day1=_timing(f, models["day1"], sigma))
