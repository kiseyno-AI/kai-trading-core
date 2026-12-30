"""Pure ETF sizing. The caller verifies observations and owns reservations and fills."""

from datetime import date, datetime, time, timedelta

from . import dual_account
from .access import KST
from .guard_account import LOTS
from .sessions import xkrx

_SYMBOLS = ("069500", "122630", "114260")


def _local(stamp):
    if isinstance(stamp, str):
        stamp = datetime.fromisoformat(stamp)
    if not isinstance(stamp, datetime) or stamp.utcoffset() is None:
        raise ValueError("timezone required")
    return stamp.astimezone(KST)


def _bounds(session):
    if (
        type(session) is not str
        or date.fromisoformat(session).isoformat() != session
        or not xkrx().is_session(session)
    ):
        raise ValueError("expected KRX session")
    return xkrx().session_open(session), xkrx().session_close(session)


def _shares(values):
    if (
        not isinstance(values, dict)
        or values.keys() - set(_SYMBOLS)
        or any(type(qty) is not int or qty < 0 for qty in values.values())
    ):
        raise ValueError("invalid ETF inventory")
    return [values.get(symbol, 0) for symbol in _SYMBOLS]


def _book(inventory, *, initial=False):
    book = dual_account.accounts()
    if not isinstance(inventory, dict) or inventory.keys() != book.keys():
        raise ValueError("both segregated strategies required")
    for name, account in book.items():
        rows = inventory[name]
        if not isinstance(rows, (tuple, list)) or len(rows) != LOTS:
            raise ValueError("missing funded lot")
        for index, row in enumerate(rows):
            if not isinstance(row, dict) or "cash" not in row:
                raise ValueError("invalid lot")
            cash, available, reserved = (row.get(key) for key in ("cash", "available", "reserved"))
            holdings, sales = _shares(row.get("holdings")), _shares(row.get("reserved_sales"))
            prior = row.get("fraction", dual_account.LEVERAGED_FRACTION if holdings[1] else 0.0)
            if (
                any(type(v) is not int or v < 0 for v in (cash, available, reserved))
                or cash != available + reserved
                or not (cash or any(holdings))
                or any(q > held for q, held in zip(sales, holdings, strict=True))
                or (initial and (any(holdings) or reserved or prior))
            ):
                raise ValueError("inconsistent or unfunded lot")
            account["lots"][index] = [cash, *holdings, prior]
    dual_account.validate(book)
    return book


def freeze(preview, inventory, *, first_session: str, now: datetime) -> dict:
    """Use a verified dual_targets.preview and the funded session, never the paper slot."""
    day = preview.get("session")
    opening, _ = _bounds(day)
    _bounds(first_session)
    stamp = _local(now)
    captured = _local(preview.get("captured"))
    checked = _local(preview.get("checked_at"))
    prior = xkrx().previous_session(day).date()
    if (
        first_session > day
        or preview.get("signal_day") != prior.isoformat()
        or stamp.date().isoformat() != day
        or checked.date() != stamp.date()
        or not datetime.combine(prior, time(19), KST) <= captured < datetime.combine(stamp.date(), time(8), KST)
        or not captured <= checked <= stamp < opening
    ):
        raise ValueError("stale or premature ETF observation")
    prices = preview.get("reference_closes_krw")
    signal = preview.get("signal")
    if (
        not isinstance(prices, dict)
        or set(prices) != set(_SYMBOLS)
        or not isinstance(signal, dict)
        or not {"broad", "guard", "day1", "leveraged_fraction", "emergency"} <= signal.keys()
        or type(signal["guard"]) is not bool
        or signal["leveraged_fraction"] not in (0, dual_account.LEVERAGED_FRACTION)
        or (signal["guard"] and signal["leveraged_fraction"])
    ):
        raise ValueError("invalid ETF observation")
    slot = (len(xkrx().sessions_in_range(first_session, day)) - 1) % LOTS
    book = _book(inventory, initial=first_session == day)
    targets = dual_account.plan(book, slot, [prices[s] for s in _SYMBOLS], signal)
    return {
        "session": day,
        "first_session": first_session,
        "signal_day": preview["signal_day"],
        "slot": slot,
        "targets": targets,
        "positions": {name: [lot[1:4] for lot in account["lots"]] for name, account in book.items()},
        "executable": False,
    }


def _check_window(session, window, quotes, now):
    opening, closing = _bounds(session)
    stamp = _local(now)
    if window == "open":
        start, end = opening, opening + timedelta(minutes=1)
    elif window == "close":
        start, end = closing - timedelta(minutes=10), closing
    else:
        raise ValueError("invalid ETF window")
    if not start <= stamp < end:
        raise ValueError("outside ETF window")
    for symbol in _SYMBOLS:
        quote = quotes.get(symbol)
        if not isinstance(quote, dict) or "as_of" not in quote:
            raise ValueError("incomplete ETF quotes")
        bid, ask = quote.get("bid"), quote.get("ask")
        at = _local(quote.get("as_of"))
        if (
            type(bid) is not int
            or type(ask) is not int
            or not 0 < bid <= ask
            or not start <= at <= stamp
            or stamp - at > timedelta(seconds=5)
        ):
            raise ValueError("stale or invalid ETF quote")


def _changes(lots, target, quotes, initial, pending):
    slot = target["slot"]
    held = lots[slot][1:4]
    goal = target["shares"]
    # A retry can only finish an existing direction and quantity.
    if any(not min(a, z) <= q <= max(a, z) for a, q, z in zip(initial, held, goal, strict=True)):
        raise ValueError("holdings diverged from frozen ETF order")
    if held[1] > goal[1]:
        # Do not remove the ordinary equity supporting an unfilled leverage sale.
        return [0, goal[1] - held[1], 0]
    if any(q > n for q, n in zip(held, goal, strict=True)):
        # No estimated proceeds, even if the price would cover the next purchase.
        return [min(n - q, 0) for q, n in zip(held, goal, strict=True)]

    asks = [quotes[s]["ask"] for s in _SYMBOLS]
    if goal[1] > held[1]:
        if pending or goal[0] > held[0]:
            # An unfilled ordinary ETF buy cannot support a simultaneous leverage buy.
            goal = [goal[0], held[1], held[2]]
        else:
            conservative = [quotes[_SYMBOLS[0]]["bid"], *asks[1:]]
            goal = dual_account._cap_purchase(lots, slot, goal, conservative, target["fraction"])
    probe = lots[slot].copy()
    dual_account.guard._trade(probe, goal, asks, sell_factor=dual_account._SELL)
    return [n - q for n, q in zip(probe[1:4], held, strict=True)]


def deltas(frozen, inventory, *, window: str, quotes: dict, now: datetime) -> list[dict]:
    """Price remaining units against a fresh ledger. The result confers no trading authority.

    Re-read the ledger after fills. Closing auction limits can remain unfilled.
    Leave residual cash and units with their lot and never replay an elapsed window.
    """
    _check_window(frozen["session"], window, quotes, now)
    book = _book(inventory)
    if (
        frozen.get("executable") is not False
        or xkrx().previous_session(frozen["session"]).date().isoformat() != frozen["signal_day"]
        or frozen["targets"].keys() != book.keys()
    ):
        raise ValueError("invalid frozen session")
    rows = []
    for name, targets in frozen["targets"].items():
        positions = frozen["positions"][name].copy()
        pending = any(row["reserved"] or any(row["reserved_sales"].values()) for row in inventory[name])
        for target in targets:
            slot = target["slot"]
            if type(slot) is not int or not 0 <= slot < LOTS:
                raise ValueError("invalid frozen lot")
            dual_account._positions(name, target["shares"], target["fraction"])
            if target["when"] != window:
                if window == "close" and target["when"] == "open":
                    # An emergency conversion may precede a close rebalance of the same lot.
                    positions[slot] = target["shares"]
                continue
            snapshot = inventory[name][slot]
            if snapshot["reserved"] or any(snapshot["reserved_sales"].values()):
                continue
            changes = _changes(book[name]["lots"], target, quotes, positions[slot], pending)
            for symbol, quantity in zip(_SYMBOLS, changes, strict=True):
                if quantity:
                    rows.append(
                        {
                            "strategy": name,
                            "lot": slot,
                            "side": "buy" if quantity > 0 else "sell",
                            "symbol": symbol,
                            "quantity": abs(quantity),
                            "limit_price": quotes[symbol]["ask" if quantity > 0 else "bid"],
                        }
                    )
    return sorted(rows, key=lambda row: row["side"] == "buy")
