"""Independent virtual KODEX 200 and three-year Treasury portfolios. No broker interface."""

from math import copysign, floor, isfinite

from .forward_etf import _BUY, _SELL

START = 10_000_000
LOTS = 5
BAND = 0.05


def accounts():
    return {
        name: {"lots": [[START / LOTS, 0, 0] for _ in range(LOTS)], "peak": START, "mdd_pct": 0.0}
        for name in ("baseline", "guarded", "asymmetric")
    }


def _value(lot, prices):
    return lot[0] + lot[1] * prices[0] + lot[2] * prices[1]


def plan(book, slot, prices, signal, *, sell_factor=None):
    """Freeze the next sleeve's timing, band decision and integer quantities at T close."""
    sell_factor = _SELL if sell_factor is None else sell_factor
    if not (
        0 < sell_factor <= 1
        and 0 <= signal["broad"] <= 1
        and isfinite(signal["day1"])
        and type(signal["guard"]) is bool
        and all(0 < p < float("inf") for p in prices)
    ):
        raise ValueError("invalid allocation inputs")
    plans = {}
    for name, account in book.items():
        lot = account["lots"][slot]
        guarded = name in ("guarded", "asymmetric") and signal["guard"]
        weight = signal["broad"] * (0.5 if guarded else 1.0)
        before = _value(lot, prices)
        delta = weight - lot[1] * prices[0] / before
        when = "close" if delta * signal["day1"] < 0 else "open"
        invested = any(lot[1:])
        if invested and abs(delta) < BAND - 1e-12:
            plans[name] = {"weight": weight, "when": "hold", "shares": lot[1:]}
            continue
        # Keep the original execution clock. Only risk reductions cross the entire band.
        if name == "asymmetric" and invested and not (guarded and delta < 0):
            weight -= copysign(min(BAND, abs(delta)), delta)
        total = before
        for _ in range(4):
            changes = (total * weight - lot[1] * prices[0], total * (1 - weight) - lot[2] * prices[1])
            total = before - sum(x * ((_BUY if x > 0 else sell_factor) - 1) for x in changes)
        shares = [floor(total * w / p) for w, p in zip((weight, 1 - weight), prices, strict=True)]
        plans[name] = {"weight": weight, "when": when, "shares": shares}
    return plans


def _trade(lot, targets, prices, *, sell_factor=None):
    sell_factor = _SELL if sell_factor is None else sell_factor
    if (
        len(prices) not in (2, 3)
        or len(targets) != len(prices)
        or not all(type(v) is int and v >= 0 for v in targets)
    ):
        raise ValueError("invalid planned shares")
    sold = sum(max(0, lot[i] - n) * p for i, (n, p) in enumerate(zip(targets, prices, strict=True), 1))
    lot[0] += sold * sell_factor
    paid = 0.0
    for i, (n, p) in enumerate(zip(targets, prices, strict=True), 1):
        kept = min(lot[i], n)
        count = min(n - kept, floor(lot[0] / (p * _BUY)))
        lot[i] = kept + count
        lot[0] = max(0.0, lot[0] - count * p * _BUY)
        paid += count * p
    return sold * (1 - sell_factor) + paid * (_BUY - 1)


def settle(book, slot, plans, opening, closing):
    if len(opening) != 2 or len(closing) != 2 or not all(0 < p < float("inf") for p in (*opening, *closing)):
        raise ValueError("invalid marks")
    marks = {}
    for name, account in book.items():
        cost = 0.0
        if plans and plans[name]["when"] != "hold":
            prices = {"open": opening, "close": closing}[plans[name]["when"]]
            cost = _trade(account["lots"][slot], plans[name]["shares"], prices)
        nav = sum(_value(lot, closing) for lot in account["lots"])
        account["peak"] = max(nav, account["peak"])
        account["mdd_pct"] = min(account["mdd_pct"], (nav / account["peak"] - 1) * 100)
        marks[name] = {
            "nav": nav,
            "cost": cost,
            "return_pct": (nav / START - 1) * 100,
            "stock_pct": sum(lot[1] for lot in account["lots"]) * closing[0] / nav * 100,
            "mdd_pct": account["mdd_pct"],
        }
    return marks
