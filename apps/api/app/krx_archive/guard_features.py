"""Point-in-time KOSPI breadth and session features for the monthly paper accounts."""

from __future__ import annotations

import time
from datetime import date
from math import isfinite
from re import fullmatch

import numpy as np
from sqlalchemy import select, text
from sqlalchemy.exc import OperationalError

from app.market.daily_bar import daily_bar_integer, verified_daily_turnover
from app.market.paired_liquidity import _amount

from .access import now
from .sessions import xkrx

MIN_BREADTH = 350


def _read(day: date, rank_day: date | None):
    from app.db_models import DailyMarketRiskSnapshot as Risk
    from app.db_models import DailyPriceBar as Bar
    from app.db_models import DailyPykrxEnrichmentRow as Value
    from app.db_models import Symbol

    # One read-only snapshot. T-20 contributes capitalization only.
    query = (
        select(Value, Bar, Risk)
        .select_from(Value)
        .outerjoin(
            Symbol,
            (Symbol.id == Value.symbol_id)
            & (Symbol.symbol == Value.scope_key)
            & (Value.market_date == day)
            & (Symbol.market == "KOSPI")
            & (Symbol.instrument_type == "equity"),
        )
        .outerjoin(Bar, (Bar.symbol_id == Symbol.id) & (Bar.trade_date == Value.market_date))
        .outerjoin(
            Risk,
            (Risk.symbol_id == Symbol.id) & (Risk.market_date == Value.market_date),
        )
        .where(
            Value.market_date.in_([day, rank_day]),
            Value.category == "valuation_snapshot",
            Value.scope_type == "symbol",
            Value.source == "pykrx",
            Value.market == "KOSPI",
        )
    )
    return _read_only(query)


def _read_only(query):
    from app.db import IsolatedSessionLocal

    with IsolatedSessionLocal() as db:
        db.execute(text("SET TRANSACTION READ ONLY"))
        db.execute(text("SET LOCAL statement_timeout='4s'"))
        db.execute(text("SET LOCAL lock_timeout='300ms'"))
        if db.scalar(text("SHOW transaction_read_only")) != "on":
            raise ValueError("read-only access required")
        return db.execute(query).all()


def _paired_amount(value, bar, risk, cutoff):
    # A valuation mark is not a candle. Require a complete matching KIS J
    # candle and independently dated volume and cash before using a different close.
    if (
        risk is None
        or risk.market_code != "J"
        or risk.source != "kis_quote2_snapshot_v1"
        or risk.source_endpoint != "inquire-price-2"
        or bar.source != "pykrx"
    ):
        return None
    fields = {
        "trade_date": bar.trade_date.isoformat(),
        "captured_at": bar.captured_at.isoformat(),
        "open_price": bar.open_price,
        "high_price": bar.high_price,
        "low_price": bar.low_price,
        "close_price": bar.close_price,
        "volume": bar.volume,
    }
    try:
        amount = _amount(value.scope_key, "KOSPI", fields, risk, value, cutoff)
    except (KeyError, TypeError, ValueError, OverflowError):
        return None
    return amount if not bar.turnover or bar.turnover == amount else None


def _session(day, rank_day, current, prior, rank_caps, *, include_turnover=False):
    caps = {}
    ranks = {} if rank_caps is None else rank_caps
    moves, amounts, positions = [], [], []
    close_time = xkrx().session_close(day.isoformat())
    cutoff = min(now(), xkrx().next_open(close_time))
    lookup = rank_day if rank_caps is None else None
    try:
        rows = _read(day, lookup)
    except OperationalError:
        # A launch at login can precede Postgres readiness by a few seconds.
        time.sleep(2)
        rows = _read(day, lookup)
    for value, bar, risk in rows:
        stamp = value.market_date
        key = f"KOSPI-{value.scope_key}"
        if stamp != day and (rank_caps is not None or stamp != rank_day):
            raise ValueError("unexpected valuation date")
        expected, weights = (current, caps) if stamp == day else (prior, ranks)
        if key not in expected:
            continue
        if not isinstance(value.payload, dict) or not value.payload:
            raise ValueError("invalid KOSPI valuation")
        price, volume, shares, cap = (
            daily_bar_integer(value.payload.get(field))
            for field in ("close_price", "volume", "listed_shares", "market_cap")
        )
        if key in weights or price != expected[key] or not volume or not shares or cap != price * shares:
            raise ValueError("inconsistent KOSPI valuation")
        weights[key] = cap
        if stamp != day or bar is None:
            continue
        if not all(
            close_time <= t < cutoff
            for t in (
                bar.captured_at,
                value.captured_at,
                value.created_at,
                value.updated_at,
            )
        ):
            continue
        op, hi, lo, close = (
            bar.open_price,
            bar.high_price,
            bar.low_price,
            bar.close_price,
        )
        if not (0 < lo <= min(op, close) <= max(op, close) <= hi):
            continue
        if close != price:
            amount = _paired_amount(value, bar, risk, cutoff)
        else:
            amount = verified_daily_turnover(
                low=lo,
                high=hi,
                volume=bar.volume,
                source_volume=bar.volume,
                amount=bar.turnover,
            ) or verified_daily_turnover(
                low=lo,
                high=hi,
                volume=bar.volume,
                source_volume=volume,
                amount=value.payload.get("trading_value"),
            )
        if amount:
            moves.append(close > op)
            amounts.append(amount)
            if hi > lo:
                positions.append((close - lo) / (hi - lo))
    if (
        caps.keys() != current.keys()
        or ranks.keys() != prior.keys()
        or not all(type(v) in (int, float) and isfinite(v) and v > 0 for v in ranks.values())
    ):
        raise ValueError("incomplete KOSPI capitalization")
    valid = len(moves) >= 0.95 * len(current) and bool(positions)
    turnover = sum(amounts) if valid else None
    return ranks, {
        **({"turnover": turnover} if include_turnover else {}),
        "oc_count": len(moves),
        "universe_count": len(current),
        "oc_adv": float(np.mean(moves)) if valid else None,
        "oc_up_value": sum(a for a, up in zip(amounts, moves, strict=True) if up) / turnover if turnover else None,
        "oc_clv": float(np.mean(positions)) if valid else None,
        "top2_weight": sum(sorted(caps.values())[-2:]) / sum(caps.values()),
    }


def common_closes(closes: dict[str, int]) -> dict[str, int]:
    return {k: v for k, v in closes.items() if k.startswith("KOSPI-") and k.endswith("0")}


def _universe(closes: dict[str, int]) -> dict[str, int]:
    current = common_closes(closes)
    if len(current) < MIN_BREADTH:
        raise ValueError("incomplete KOSPI universe")
    if not all(fullmatch(r"KOSPI-[A-Z0-9]{5}0", key) for key in current):
        raise ValueError("invalid KOSPI identity")
    if any(type(v) is not int or v <= 0 for v in current.values()):
        raise ValueError("invalid close price")
    return current


def session_timing(day: date, closes: dict[str, int], *, include_turnover: bool = False):
    """Recheck an unfilled timing input without replaying the rolling price window."""
    return _session(day, None, _universe(closes), {}, {}, include_turnover=include_turnover)[1]


def features(
    day: date, closes: list[dict[str, int]], *, rank_caps: dict[str, float] | None = None
) -> dict[str, float | None]:
    """Use T-20 size ranks before screening for continuous data through T."""
    if len(closes) != 61:
        raise ValueError("expected 61 trading sessions")
    prior, current = _universe(closes[-21]), _universe(closes[-1])
    if any(type(v) is not int or v <= 0 for row in closes for v in row.values()):
        raise ValueError("invalid close price")
    rank_day = xkrx().session_offset(day.isoformat(), -20).date()
    ranks, result = _session(day, rank_day, current, prior, rank_caps)
    codes = sorted(prior, key=lambda key: (-ranks[key], key))
    prices = np.array([[row.get(code, np.nan) for code in codes] for row in closes], dtype=np.float32)
    changes = prices[1:] / prices[:-1] - 1
    for n in (20, 60):
        window = changes[-n:]
        valid = (np.abs(window) <= 0.305).all(0) & (window != 0).any(0)
        if valid.sum() < MIN_BREADTH:
            raise ValueError("incomplete KOSPI breadth")
        above = prices[-1] > prices[-n:].mean(0, dtype=float)
        result[f"k_above{n}"] = float(above[valid].mean())
        if n == 60:
            history = prices[:-1, valid]
            last = prices[-1, valid]
            result["k_nhnl60"] = float((last > history.max(0)).mean() - (last < history.min(0)).mean())
        else:
            # The size study uses integer price bounds at the inclusive 30.5% cutoff.
            series = prices[-21:].astype(float)
            valid = (200 * np.abs(np.diff(series, axis=0)) <= 61 * series[:-1]).all(0) & (np.ptp(series, 0) > 0)
            k = len(codes) // 3
            for name, part in (("large", slice(k)), ("mid", slice(k, -k)), ("small", slice(-k, None))):
                if valid[part].sum() < 100:
                    raise ValueError("incomplete KOSPI size group")
                result[name + "_above20"] = float(above[part][valid[part]].mean())
    return result
