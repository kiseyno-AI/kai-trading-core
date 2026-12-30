"""Offline only. Exercise the real ETF planner with deterministic mock prices and signals.

Pass settled snapshots again after each fill. The closing scenario assumes the
opening target was acquired and four intervening rotations are out of scope.
No broker or account is opened. A closing auction fill is a simulator assumption.
"""

import json
from datetime import datetime

from app.krx_archive.dual_rebalance import deltas, deltas_half, freeze, freeze_half

_PRICES = {"069500": 10_000, "122630": 11_300, "114260": 12_600}
_FIRST = "2027-01-04"


def _lot(cash=1_000_000, **holdings):
    return {"cash": cash, "reserved": 0, "available": cash, "holdings": holdings, "reserved_sales": {}}


def _baseline(stage, *, half=False):
    funds = {name: [_lot() for _ in range(5)] for name in ("plain", "leveraged")}
    if stage == "close":
        # Fixed initial state so polling after each partial sale never resizes the target.
        funds["plain"][0] = _lot(10_000, **{"069500": 99})
        if half:
            funds["leveraged"][0] = _lot(14_100, **{"069500": 50, "122630": 43})
        else:
            funds["leveraged"][0] = _lot(15_500, **{"069500": 25, "122630": 65})
    return funds


def exercise(inventory, stage, *, half=False):
    """Return one ordered batch from a pre-open freeze and the caller's current ledger."""
    if stage not in ("open", "close"):
        raise ValueError("expected open or close")
    if type(half) is not bool:
        raise ValueError("expected boolean policy selector")
    opening = stage == "open"
    day, prior, clock = (_FIRST, "2026-12-30", "10:00:01") if opening else ("2027-01-11", "2027-01-08", "15:20:01")
    checked = f"{day}T08:05:00+09:00"
    now = f"{day}T{clock}+09:00"
    preview = {
        "session": day,
        "signal_day": prior,
        "captured": f"{prior}T20:00:00+09:00",
        "checked_at": checked,
        "reference_closes_krw": _PRICES,
        "signal": {
            "broad": float(opening),
            "guard": not opening,
            "leveraged_fraction": 0.75 if opening else 0.0,
            "day1": 0.1,
            "emergency": False,
        },
    }
    prepare, changes = (freeze_half, deltas_half) if half else (freeze, deltas)
    frozen = prepare(preview, _baseline(stage, half=half), first_session=_FIRST, now=datetime.fromisoformat(checked))
    quotes = {code: {"bid": price, "ask": price, "as_of": now} for code, price in _PRICES.items()}
    orders = changes(frozen, inventory, window=stage, quotes=quotes, now=datetime.fromisoformat(now))
    return {"session": day, "now": now, "quotes": quotes, "orders": orders}


if __name__ == "__main__":
    print(json.dumps([exercise(_baseline(stage), stage) for stage in ("open", "close")]))
