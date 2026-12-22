"""Point-in-time KOSPI breadth and session features for the monthly paper accounts."""

from __future__ import annotations

from datetime import date
from math import isfinite
from re import fullmatch

import numpy as np

from app.market.daily_bar import daily_bar_integer, verified_daily_turnover

from .sessions import xkrx


def _read(day: date, rank_day: date | None):
    from app.db import isolated_engine

    with isolated_engine.connect() as conn, conn.begin():
        conn.exec_driver_sql("SET TRANSACTION READ ONLY")
        conn.exec_driver_sql("SET LOCAL statement_timeout='4s'")
        conn.exec_driver_sql("SET LOCAL lock_timeout='300ms'")
        if conn.exec_driver_sql("SHOW transaction_read_only").scalar_one() != "on":
            raise ValueError("read-only access required")
        return conn.exec_driver_sql(
            """
            SELECT v.market_date, v.scope_key, v.payload->>'close_price', v.payload->>'volume',
                   v.payload->>'listed_shares', v.payload->>'market_cap', v.payload->>'trading_value',
                   b.open_price, b.high_price, b.low_price, b.close_price, b.volume, b.turnover
            FROM daily_pykrx_enrichment_rows v
            LEFT JOIN symbols s ON s.symbol = v.scope_key AND v.market_date = %s
            LEFT JOIN daily_price_bars b ON b.symbol_id = s.id AND b.trade_date = v.market_date
            WHERE v.market_date IN (%s, %s) AND v.category='valuation_snapshot' AND v.source='pykrx'
              AND v.scope_type='symbol' AND v.market='KOSPI'
        """,
            (day, day, rank_day),
        ).all()


def _session(day, rank_day, current, prior, rank_caps):
    caps = {}
    ranks = {} if rank_caps is None else rank_caps
    moves, amounts, positions = [], [], []
    for stamp, code, price, volume, shares, cap, value, op, hi, lo, close, qty, turnover in _read(
        day, rank_day if rank_caps is None else None
    ):
        key = f"KOSPI-{code}"
        if stamp != day and (rank_caps is not None or stamp != rank_day):
            raise ValueError("unexpected valuation date")
        expected, weights = (current, caps) if stamp == day else (prior, ranks)
        if key not in expected:
            continue
        price, volume, shares, cap = map(daily_bar_integer, (price, volume, shares, cap))
        if key in weights or price != expected[key] or not volume or not shares or cap != price * shares:
            raise ValueError("inconsistent KOSPI valuation")
        weights[key] = cap
        if stamp != day or close != price or not op or not (0 < lo <= min(op, close) <= max(op, close) <= hi):
            continue
        amount = verified_daily_turnover(low=lo, high=hi, volume=qty, source_volume=qty, amount=turnover)
        if not amount:
            amount = verified_daily_turnover(low=lo, high=hi, volume=qty, source_volume=volume, amount=value)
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
    return ranks, {
        "oc_count": len(moves),
        "universe_count": len(current),
        "oc_adv": float(np.mean(moves)) if valid else None,
        "oc_up_value": sum(a for a, up in zip(amounts, moves, strict=True) if up) / sum(amounts) if valid else None,
        "oc_clv": float(np.mean(positions)) if valid else None,
        "top2_weight": sum(sorted(caps.values())[-2:]) / sum(caps.values()),
    }


def features(
    day: date, closes: list[dict[str, int]], *, rank_caps: dict[str, float] | None = None
) -> dict[str, float | None]:
    """Use T-20 size ranks before screening for continuous data through T."""
    if len(closes) != 61:
        raise ValueError("expected 61 trading sessions")
    prior, current = [
        {key: price for key, price in row.items() if key.startswith("KOSPI-") and key.endswith("0")}
        for row in (closes[-21], closes[-1])
    ]
    if min(len(prior), len(current)) < 350:
        raise ValueError("incomplete KOSPI universe")
    if any(type(v) is not int or v <= 0 for row in closes for v in row.values()):
        raise ValueError("invalid close price")
    if not all(fullmatch(r"KOSPI-[A-Z0-9]{5}0", key) for key in prior.keys() | current.keys()):
        raise ValueError("invalid KOSPI identity")
    rank_day = xkrx().session_offset(day.isoformat(), -20).date()
    ranks, result = _session(day, rank_day, current, prior, rank_caps)
    codes = sorted(prior, key=lambda key: (-ranks[key], key))
    prices = np.array([[row.get(code, np.nan) for code in codes] for row in closes], dtype=np.float32)
    changes = prices[1:] / prices[:-1] - 1
    for n in (20, 60):
        window = changes[-n:]
        valid = (np.abs(window) <= 0.305).all(0) & (window != 0).any(0)
        if valid.sum() < 350:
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
