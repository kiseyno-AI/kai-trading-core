"""Offline, close-time equity budgets, defensive caps and recovery experiments."""

import numpy as np
import pandas as pd

from .trend_rotation import confirmed_state


def budget(frame):
    """Raise risk only when existing sustained rally forecasts and breadth agree."""
    if (
        not frame.index.is_unique
        or not frame.index.is_monotonic_increasing
        or len(frame) < 21
    ):
        raise ValueError("expected ordered close history")
    price = frame.stock_close
    direction = confirmed_state(frame)
    forecasts = frame[["price_sustained_bull42", "price_sustained_bull63"]]
    if not forecasts.iloc[20:].apply(lambda s: s.between(0, 1)).all().all():
        raise ValueError("expected both completed forecasts")
    strong = (direction == 1) & (forecasts.mean(axis=1) >= 0.25)
    vol = np.log(price).diff().rolling(20).std() * np.sqrt(252)
    base = 0.15 / vol.clip(lower=0.001)
    return pd.DataFrame({"base": base, "boost": base.where(~strong, base * 1.2)}).clip(
        upper=1.0
    )


def defensive_cap(frame):
    """Limit exposure in 25-point steps. Keep the 200-day warmup unknown."""
    from .trend_rotation import _groups, price_state

    close = frame.stock_close
    risk = pd.concat(
        [
            close < close.rolling(200).mean(),
            price_state(close) < 0,
            (_groups(frame) < 0.5).sum(axis=1) >= 2,
            close <= 0.92 * close.rolling(20).max(),
        ],
        axis=1,
    )
    return (1 - risk.sum(axis=1) * 0.25).where(close.rolling(200).mean().notna())


def rebound(frame):
    """Large prior-loser cohort recovering alongside aggregate advances."""
    price = frame.stock_close
    ratios = frame[["loser_adv", "up_value"]]
    if (
        not np.isfinite(price).all()
        or (price <= 0).any()
        or ((ratios < 0) | (ratios > 1)).any().any()
    ):
        raise ValueError("invalid prices or recovery share")
    return (
        (price.diff() > 0)
        & (frame.loser_n >= 10)
        & ratios.ge(0.55).fillna(False).all(axis=1)
    )


def reentry_plan(target, defensive, pulse, scheduled, *, fraction=0.25):
    """One partial step following a scheduled defensive target.

    The caller supplies close-time decisions, never retrospective durations.
    Attempt at most once until defense clears. Resume the existing policy on
    its next review. This is a target study, not evidence of executed fills.
    """
    if (
        not 0 < fraction <= 1
        or not target.between(0, 1).all()
        or not target.index.is_unique
        or not target.index.is_monotonic_increasing
    ):
        raise ValueError("need ordered, finite long-only weights")
    for mask in (defensive, pulse, scheduled):
        if (
            not mask.index.equals(target.index)
            or not pd.api.types.is_bool_dtype(mask)
            or mask.isna().any()
        ):
            raise ValueError("expected aligned boolean conditions")
    eligible = False
    attempted = False
    equity = target.to_numpy(dtype=float, copy=True)
    extra = np.zeros(len(target), dtype=bool)
    for i, (protect, signal, due) in enumerate(
        zip(defensive, pulse, scheduled, strict=True)
    ):
        if not protect:
            eligible = attempted = False
        elif eligible and not attempted and signal and equity[i] < fraction:
            equity[i] = fraction
            extra[i] = True
            attempted = True
        if due:
            eligible = protect and equity[i] < fraction
    return pd.DataFrame({"equity": equity, "extra": extra}, index=target.index)
