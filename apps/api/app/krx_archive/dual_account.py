"""Two paper portfolios funded once in equal shares. Prices are 069500, 122630, 114260."""

from copy import deepcopy
from math import isfinite

from . import guard_account as guard

# The ETF study uses the same buy multiplier but excludes 20 bp of equity tax on sales.
_SELL = 0.9985 * 0.99996654028
_NAMES = ("plain", "leveraged")
LEVERAGED_FRACTION = 0.75


def accounts(total: int = guard.START):
    if type(total) is not int or total <= 0:
        raise ValueError("invalid initial capital")
    book = {
        name: {
            "start": total / 2,
            "peak": total / 2,
            "mdd_pct": 0.0,
            # Cash, three whole-share positions and the last frozen leverage fraction.
            "lots": [[total / (2 * guard.LOTS), 0, 0, 0, 0.0] for _ in range(guard.LOTS)],
        }
        for name in _NAMES
    }
    # Keep the aggregate high-water mark alongside the first book, without a third investable account.
    book["plain"].update(combined_peak=total, combined_mdd_pct=0.0)
    return book


def _finite(v):
    return type(v) in (int, float) and isfinite(v)


def _prices(prices):
    if len(prices) != 3 or not all(_finite(p) and p > 0 for p in prices):
        raise ValueError("invalid price triple")


def _valid_fraction(fraction):
    # Preserve the previous range for already frozen orders. Only the new model can exceed it.
    return _finite(fraction) and (0 <= fraction <= 0.5 or fraction == LEVERAGED_FRACTION)


def _positions(name, shares, fraction):
    if (
        len(shares) != 3
        or not all(type(n) is int and n >= 0 for n in shares)
        or not _valid_fraction(fraction)
        or (name == "plain" and fraction)
        or (shares[1] and not fraction)
    ):
        raise ValueError("invalid ETF mix")


def _check_drawdown(peak, mdd, start):
    if not _finite(peak) or peak < start or not _finite(mdd) or not -100 <= mdd <= 0:
        raise ValueError("invalid drawdown history")


def validate(book):
    if set(book) != set(_NAMES) or book["plain"]["start"] != book["leveraged"]["start"]:
        raise ValueError("invalid capital split")
    for name, account in book.items():
        if len(account["lots"]) != guard.LOTS or not _finite(account["start"]) or account["start"] <= 0:
            raise ValueError("invalid paper account")
        _check_drawdown(account["peak"], account["mdd_pct"], account["start"])
        for cash, stock, lev, bond, fraction in account["lots"]:
            _positions(name, (stock, lev, bond), fraction)
            if not _finite(cash) or cash < 0 or not (cash or stock or lev or bond):
                raise ValueError("invalid paper lot")
    plain = book["plain"]
    _check_drawdown(plain["combined_peak"], plain["combined_mdd_pct"], plain["start"] * 2)


def _ratio(fraction):
    # Leveraged value / plain equity value. Legacy fills retain their 1:1 ceiling.
    return 3 if fraction == LEVERAGED_FRACTION else 1


def _deficit(lots, slot, prices, ratio):
    # Cover any excess in the other sleeves without borrowing their headroom.
    return max(0, sum(
        lot[2] * prices[1] - ratio * lot[1] * prices[0]
        for i, lot in enumerate(lots) if i != slot
    ))


def _equity_split(lots, slot, prices, equity, fraction):
    stock, leveraged, _ = prices
    held = lots[slot][2]
    ratio = _ratio(fraction)

    def capacity(deficit):
        # Maximize min(ratio * plain - deficit, equity - plain) over whole plain shares.
        # The maximum must be next to the intersection of the two lines.
        lower = int((equity + deficit) / ((ratio + 1) * stock)) * stock
        return int(max(ratio * lower - deficit, equity - (lower + stock)) / leveraged)

    # Every scheduled rebalance respects the sleeve limit, including partial
    # sales. Other sleeves' drift can only restrict additional purchases.
    lev = min(int(equity * fraction / leveraged + 1e-10), capacity(0))
    if lev > held:
        lev = min(lev, max(held, capacity(_deficit(lots, slot, prices, ratio))))
    plain = int((equity - lev * leveraged) / stock + 1e-9)
    return plain, lev


def _cap_purchase(lots, slot, shares, prices, fraction):
    lot = lots[slot]
    if shares[1] <= lot[2]:
        return shares
    # Buy plain first. A gap or cash shortfall may cut the frozen leverage
    # order, but cannot increase either order or trigger a sale due to drift.
    probe = lot.copy()
    guard._trade(probe, shares, prices, sell_factor=_SELL)
    ratio = _ratio(fraction)
    room = ratio * probe[1] * prices[0] - _deficit(lots, slot, prices, ratio)
    lev = min(shares[1], max(lot[2], int(room / prices[1])))
    return [shares[0], lev, shares[2]]


def plan(book, slot, prices, signal):
    """Freeze next-session targets before seeing either execution price."""
    validate(book)
    _prices(prices)
    if (
        type(slot) is not int or not 0 <= slot < guard.LOTS
        or not _finite(signal["broad"]) or not 0 <= signal["broad"] <= 1
        or not _finite(signal["day1"])
        or not _valid_fraction(signal["leveraged_fraction"])
        or type(signal["emergency"]) is not bool
        or (signal["emergency"] and signal["leveraged_fraction"] != 0)
    ):
        raise ValueError("invalid paper signal")
    stock, leveraged, bond = prices
    orders = {name: [] for name in _NAMES}
    for name in _NAMES:
        cash, qty, units, bonds, prior = book[name]["lots"][slot]
        virtual = qty + units * leveraged / stock
        lot = [cash, virtual, bonds]
        pct = virtual * stock / guard._value(lot, (stock, bond))
        target = signal["broad"]
        if not signal["guard"] and (virtual or bonds) and pct - target > guard.BAND:
            target += 0.5 * (pct - guard.BAND - target)
        order = guard.plan(
            {"asymmetric": {"lots": [lot]}}, 0, (stock, bond), dict(signal, broad=target), sell_factor=_SELL
        )["asymmetric"]
        fraction = signal["leveraged_fraction"] if name == "leveraged" else 0.0
        if name == "leveraged" and signal["emergency"]:
            # An already scheduled open trade replaces that sleeve's emergency conversion.
            for i, (_, held, count, fixed, _) in enumerate(book[name]["lots"]):
                if not count or (i == slot and order["when"] != "close"):
                    continue
                shares = [held + int(count * leveraged / stock), 0, fixed]
                orders[name].append({"slot": i, "when": "open", "shares": shares, "fraction": 0.0})
        if order["when"] != "hold" or abs(fraction - prior) > 1e-9:
            eq = order["shares"][0] * stock
            plain, lev = _equity_split(book[name]["lots"], slot, prices, eq, fraction)
            when = "close" if order["when"] == "close" else "open"
            orders[name].append(
                {"slot": slot, "when": when, "shares": [plain, lev, order["shares"][1]], "fraction": fraction}
            )
    return orders


def _mark(state, nav, cost, equity, leveraged, start, prefix=""):
    if not _finite(nav) or not _finite(cost) or nav <= 0:
        raise ValueError("invalid paper mark")
    peak = max(state[prefix + "peak"], nav)
    mdd = min(state[prefix + "mdd_pct"], (nav / peak - 1) * 100)
    state[prefix + "peak"] = peak
    state[prefix + "mdd_pct"] = mdd
    return {
        "nav": nav,
        "cost": cost,
        "return_pct": (nav / start - 1) * 100,
        "stock_pct": equity / nav * 100,
        "leveraged_pct": leveraged / nav * 100,
        "mdd_pct": mdd,
    }


def settle(book, orders, opens, closes):
    """Sell first, cap whole-share buys to each lot's own cash, then mark both books."""
    validate(book)
    _prices(opens)
    _prices(closes)
    if orders is not None and (set(orders) != set(_NAMES) or any(type(v) is not list for v in orders.values())):
        raise ValueError("incomplete plans")
    # Stage settlement to keep a bad second order from moving the first book.
    working = deepcopy(book)
    marks = {}
    total = [0.0] * 5
    for name in _NAMES:
        account = working[name]
        lots = account["lots"]
        cost = 0.0
        if orders is not None:
            filled = set()
            for order in orders[name]:
                slot, when = order["slot"], order["when"]
                if (
                    type(slot) is not int or not 0 <= slot < guard.LOTS or when not in ("open", "close")
                    or (slot, when) in filled or (slot, "close") in filled
                ):
                    raise ValueError("invalid paper order")
                filled.add((slot, when))
                _positions(name, order["shares"], order["fraction"])
                lot = lots[slot]
                prices = {"open": opens, "close": closes}[order["when"]]
                shares = _cap_purchase(lots, slot, order["shares"], prices, order["fraction"])
                cost += guard._trade(lot, shares, prices, sell_factor=_SELL)
                lot[4] = order["fraction"]
        leveraged = sum(lot[2] for lot in lots) * closes[1]
        equity = sum(lot[1] for lot in lots) * closes[0] + leveraged
        nav = equity + sum(lot[3] for lot in lots) * closes[2] + sum(lot[0] for lot in lots)
        amounts = (nav, cost, equity, leveraged, account["start"])
        marks[name] = _mark(account, *amounts)
        total = [x + y for x, y in zip(total, amounts, strict=True)]
    marks["combined"] = _mark(working["plain"], *total, prefix="combined_")
    validate(working)
    book.update(working)
    return marks
