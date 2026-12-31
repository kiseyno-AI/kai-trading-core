"""Daily paper allocations from the frozen breadth and residual-flow model."""

import numpy as np
import pandas as pd

from .dual_account import LEVERAGED_FRACTION
from .guard_signal import _cap
from .sessions import xkrx

MIN_FLOW_SESSIONS = 48


def _forecast(f, vol, fit):
    shapes = {
        "xavg": (4,), "xsd": (4,), "cavg": (11,), "csd": (11,),
        "residual": (12, 4), "sd": (4,), "beta": (4,), "norm": (),
    }
    fit = {key: np.asarray(fit.get(key), dtype=float) for key in shapes}
    for key, value in fit.items():
        if value.shape != shapes[key] or not np.isfinite(value).all():
            raise ValueError("invalid frozen flow fit")
        if key in ("xsd", "csd", "sd", "norm") and not (value > 0).all():
            raise ValueError("invalid frozen flow scale")

    gap = (f.oc_up_value - f.oc_adv).tail(20)
    if gap.isna().any():
        # An older gap invalidates the 20-day adjustment, never average over fewer days.
        return None
    spread = (f.small_above20 + f.mid_above20) / 2 - f.large_above20
    five = gap.tail(5).mean()
    x = np.array([five, five - gap.mean(), spread.diff(5).iat[-1], f.top2_weight.diff(20).iat[-1]])
    log = np.log(f.stock_close)
    controls = np.array([
        *(log.diff(days).iat[-1] for days in (1, 5, 20, 60)),
        vol,
        (log.iat[-1] - np.log(f.stock_close.tail(60).mean())) / (vol * np.sqrt(60)),
        f.oc_adv.iat[-1], f.oc_adv.tail(5).mean(), f.k_above20.iat[-1], f.k_above60.iat[-1], f.k_nhnl60.iat[-1],
    ])
    scaled = np.clip((x - fit["xavg"]) / fit["xsd"], -3, 3)
    nuisance = np.clip((controls - fit["cavg"]) / fit["csd"], -3, 3)
    residual = scaled - np.r_[1.0, nuisance] @ fit["residual"]
    forecast = float((residual / fit["sd"]) @ fit["beta"] / fit["norm"])
    if not np.isfinite(forecast):
        raise ValueError("nonfinite residual forecast")
    return forecast


def _leverage_stop(flows, prices, vol, prior):
    # Three scores require 60 previous samples and 20 prior turnover values.
    # Preserve the original minimum windows (30 and 15) on a short feed.
    if not isinstance(flows, list) or len(flows) < MIN_FLOW_SESSIONS:
        return "flow_unavailable"
    keys = ("foreign_futures", "foreign_spot", "turnover")
    # Reject corrupt input even when a later gap would hide the bad row.
    previous, streak = -1, 0
    for row in flows:
        if (
            not isinstance(row, dict) or not isinstance(row.get("date"), str)
            or row["date"] not in prices.index
            or any(type(row.get(k)) not in (float, int) or not abs(row[k]) < 2**63 for k in keys)
            or row["turnover"] < 1
        ):
            return "flow_unavailable"
        position = prices.index.get_loc(row["date"])
        if position <= previous:
            return "flow_unavailable"
        streak = streak + 1 if position == previous + 1 else 1
        previous = position
    if previous != len(prices) - 1 or streak < MIN_FLOW_SESSIONS:
        return "flow_unavailable"
    f = pd.DataFrame(flows[-min(83, streak):])
    turnover = f.turnover.shift().rolling(20, min_periods=15).mean()
    values = pd.DataFrame({"futures": f.foreign_futures, "spot": f.foreign_spot / turnover})
    scale = values.rolling(60, min_periods=30).std().shift().tail(3)
    if not np.isfinite(scale).all().all() or not (scale > 0).all().all():
        return "flow_unavailable"
    scores = values.tail(3) / scale
    if not np.isfinite(scores).all().all():
        return "flow_unavailable"
    sums = scores.clip(-4, 4).sum()
    if vol * np.sqrt(252) > 0.25 and (sums < -2).all():
        return "joint_selloff"
    if prior["blocked"] and prices.iat[-1] <= prices.tail(10).mean():
        return "awaiting_recovery"
    return None


def signal(history, decision, fit, prior, flows):
    """Return the next close-to-session allocation without reading an account or a data feed."""
    if (
        not isinstance(prior, dict) or not isinstance(fit, dict) or not isinstance(decision, dict)
        or any(type(prior.get(k)) is not bool for k in ("shield", "latch", "relief", "blocked"))
        or type(decision.get("guard")) is not bool
        or any(type(decision.get(k)) not in (int, float) for k in ("day1", "broad"))
        or not -1 <= decision["day1"] <= 1 or not 0 <= decision["broad"] <= 1
    ):
        raise ValueError("invalid allocation inputs")
    if len(history) < 200:
        raise ValueError("insufficient market history")
    f = pd.DataFrame(history).set_index("date")
    if not f.index.equals(xkrx().sessions_in_range(f.index[0], f.index[-1]).strftime("%Y-%m-%d")):
        raise ValueError("noncontiguous market history")
    shares = f.tail(21)[["small_above20", "mid_above20", "large_above20", "top2_weight", "k_above60"]]
    # The upstream timing model requires five complete sessions. Only the
    # residual adjustment depends on participation from the preceding 15.
    for age, row in enumerate(reversed(history[-20:])):
        for field in ("oc_adv", "oc_up_value"):
            value = row.get(field)
            if age >= 5 and value is None:
                continue
            if type(value) not in (int, float) or not 0 <= value <= 1:
                raise ValueError("invalid market timing")
    if (
        not np.isfinite(f.stock_close).all() or not (f.stock_close > 0).all()
        or not f.k_above20.between(0, 1).all()
        or not ((shares >= 0) & (shares <= 1)).all().all()
        or not -1 <= f.k_nhnl60.iat[-1] <= 1
    ):
        raise ValueError("invalid market inputs")
    prices = f.stock_close
    vol = np.log(prices.tail(21)).diff().std()
    if not np.isfinite(vol) or vol <= 0:
        raise ValueError("invalid volatility")
    forecast = _forecast(f, vol, fit)
    current, ma200 = prices.iat[-1], prices.tail(200).mean()
    breadth = f.k_above20.iat[-1]
    # A missed order cutoff must not erase a defensive transition in the observations.
    cap = _cap(prices, f.k_above20)
    shield, relief = cap < 1, cap == 0.5

    guard = decision["guard"]
    broad = decision["broad"]
    if not guard and forecast is not None:
        step = min(max(0.0, cap - broad), 0.1 * np.clip(forecast, -1, 1))
        broad = float(np.clip(broad + step, 0.0, 1.0))
    bull = not guard and not shield and current > ma200 and prices.tail(60).mean() > prices.iloc[-80:-20].mean()
    latch = bool(bull and (breadth > 0.5 or (prior["latch"] and breadth >= 0.4)))
    reason = _leverage_stop(flows, prices, vol, prior)
    blocked = reason is not None
    return {
        "broad": 1.0 if latch else broad, "guard": guard, "day1": decision["day1"],
        "leveraged_fraction": LEVERAGED_FRACTION if bull and not blocked else 0.0, "emergency": blocked, "reason": reason,
        "state": {"latch": latch, "shield": shield, "relief": relief, "blocked": blocked}, "forecast": forecast,
    }
