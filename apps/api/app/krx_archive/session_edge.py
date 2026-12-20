"""Research-only session signals. No broker, portfolio or runtime dependencies."""

import numpy as np
import pandas as pd


def late_recovery(bars: pd.DataFrame) -> pd.Series:
    """Use two adjacent 30-minute windows ending at 15:10 KST."""
    values = bars[["r30", "v30", "vprev30"]]
    return (
        np.isfinite(values).all(axis=1)
        & bars.full60.eq(1)
        & (bars.r30 > 0)
        & (bars.vprev30 > 0)
        & (bars.v30 > bars.vprev30)
    ).fillna(False)


def before_open(sessions: pd.DatetimeIndex, observations: pd.Series) -> pd.Series:
    """Latest new reading after the preceding regular close through 08:30 KST.

    Pass consecutive KRX dates and timezone-aware availability timestamps.
    A silent night leaves a missing value, not yesterday's recommendation.
    """
    ticks = observations.index
    if (
        not isinstance(ticks, pd.DatetimeIndex)
        or ticks.tz is None
        or sessions.tz is not None
        or not sessions.equals(sessions.normalize())
        or any(
            not ix.is_monotonic_increasing or not ix.is_unique
            for ix in (sessions, ticks)
        )
        or not np.isfinite(observations).all()
    ):
        raise ValueError("expected distinct ordered dates and timestamped data")
    local = sessions.tz_localize("Asia/Seoul")
    cutoffs = local + pd.Timedelta(hours=8, minutes=30)
    closes = local + pd.Timedelta(hours=15, minutes=30)
    last = ticks.searchsorted(cutoffs, side="right")
    valid = last[1:] > ticks.searchsorted(closes[:-1], side="right")
    result = pd.Series(np.nan, index=sessions)
    result.iloc[1:] = (
        np.where(valid, observations.to_numpy()[last[1:] - 1], np.nan)
        if len(ticks)
        else np.nan
    )
    return result


def persistent_decline(stock_open, bond_open):
    """42-session relative loss of at least 5%, underwater at least 28 times."""
    stock = np.asarray(stock_open, dtype=float)
    bond = np.asarray(bond_open, dtype=float)
    if (
        stock.ndim != 1
        or stock.shape != bond.shape
        or not np.isfinite([stock, bond]).all()
        or (stock <= 0).any()
        or (bond <= 0).any()
    ):
        raise ValueError("expected aligned positive opening prices")
    y = np.full(len(stock), np.nan)
    if len(y) > 43:
        paths = np.lib.stride_tricks.sliding_window_view((stock / bond)[1:], 43)
        y[:-43] = (paths[:, -1] <= 0.95 * paths[:, 0]) & (
            (paths[:, 1:] < paths[:, :1]).sum(axis=1) >= 28
        )
    return y


def decline_risk(panel: pd.DataFrame) -> pd.DataFrame:
    """Frozen forward risk estimates, trained only on completed outcomes."""
    from . import turning_points as tp
    from .trend_rotation import _fit

    f = tp._panel(panel)
    close = f.stock_close
    participation = f[["k_above20", "k_above60", "k_nhnl60"]]
    if (
        not np.isfinite(close).all()
        or (close <= 0).any()
        or not participation.iloc[tp.WARMUP :, :2]
        .apply(lambda s: s.between(0, 1))
        .all()
        .all()
        or not participation.k_nhnl60.iloc[tp.WARMUP :].between(-1, 1).all()
    ):
        raise ValueError("invalid closing prices or participation")
    price = np.column_stack(
        [
            close / close.shift(5) - 1,
            close / close.shift(60) - 1,
            np.log(close).diff().rolling(20).std(),
        ]
    )
    designs = {"price": price, "breadth": np.column_stack([price, participation])}
    y = persistent_decline(f.stock_open, f.bond_open)
    scores = _fit(f.date, designs, [(43, ("risk",), y[:, None])])
    scores = scores.rename(
        columns={"price_risk43": "price", "breadth_risk43": "breadth"}
    )
    years = f.date.dt.year.to_numpy()
    baseline = {
        year: y[tp.WARMUP : years.searchsorted(year) - 43].mean()
        for year in range(2016, tp.FREEZE + 1)
    }
    scores["base_rate"] = scores.date.dt.year.clip(upper=tp.FREEZE).map(baseline)
    return scores
