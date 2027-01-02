"""Alternative paper targets using only the previous session's frozen evidence."""

from . import dual_account as dual


def _ceiling(signal, closes):
    """Only discretionary sales can wait. Incomplete evidence disables the delay."""
    if signal["emergency"] or signal["guard"]:
        return 0
    if len(closes) != 11 or not all(dual._finite(price) and price > 0 for price in closes):
        return 0
    if closes[-1] < min(closes[:-1]) or (
        closes[-1] < sum(closes[1:]) / 10 and closes[-2] < sum(closes[:-1]) / 10
    ):
        return 0
    state = signal.get("state", {})
    if type(state.get("shield")) is not bool or type(state.get("relief")) is not bool:
        return 0
    return 0.5 if state["relief"] else 0.25 if state["shield"] else 1.0


def _can_wait(lot, order, prices, cap):
    cash, qty, units, bonds, prior = lot
    stock, leveraged, fixed = order["shares"]
    value = qty * prices[0]
    return (
        stock < qty
        and fixed > bonds
        and not (units or prior or leveraged or order["fraction"])
        and value <= (cash + value + bonds * prices[2]) * cap + 1e-6
    )


def _confirm(lot, old, fresh):
    if not fresh:
        return None
    stock, leveraged, bonds = fresh[0]["shares"]
    if stock >= lot[1] or leveraged or bonds <= lot[3]:
        return None
    before, _, target = old["shares"]
    return dict(old, shares=[max(before, stock), 0, min(target, bonds)])


def _extra_share(lots, slot, prices, signal, trades):
    """Undo one lost round-down only on a scheduled equity increase in model two."""
    if not trades or not signal["leveraged_fraction"] or signal["guard"] or signal["emergency"]:
        return False
    (order,) = trades
    cash, qty, units, bonds, _ = lots[slot]
    stock, leveraged, fixed = order["shares"]
    if stock < qty or leveraged < units or (stock, leveraged) == (qty, units):
        return False
    stock_price, leveraged_price, bond_price = prices
    virtual = qty + units * leveraged_price / stock_price
    lot = [cash, virtual, bonds]
    before = dual.guard._value(lot, (stock_price, bond_price))
    if virtual * stock_price / before >= signal["broad"]:
        return False
    aim = dual.guard.plan(
        {"asymmetric": {"lots": [lot]}}, 0, (stock_price, bond_price), signal, sell_factor=dual._SELL
    )["asymmetric"]
    if aim["when"] == "hold":
        return False

    # Match guard.plan's four financing passes before either integer conversion.
    weight, total = aim["weight"], before
    for _ in range(4):
        moves = (total * weight - virtual * stock_price, total * (1 - weight) - bonds * bond_price)
        total = before - sum(x * ((dual.guard._BUY if x > 0 else dual._SELL) - 1) for x in moves)
    target = [stock + 1, leveraged, fixed]
    if target[0] * stock_price + leveraged * leveraged_price > weight * total + 1e-6:
        return False
    capped = dual._cap_purchase(lots, slot, target, prices, order["fraction"])
    probe = lots[slot].copy()
    dual.guard._trade(probe, capped, prices, sell_factor=dual._SELL)
    if probe[1:4] != target:
        return False
    order["shares"] = target
    return True


def plan(book, slot, prices, signal, closes, pending, *, wait: bool, one: bool):
    """Advance one contiguous session. The caller owns the session cursor."""
    orders = dual.plan(book, slot, prices, signal)
    deferred: dict[str, dict] = {}
    audit: dict[str, str] = {}
    if one and _extra_share(book["leveraged"]["lots"], slot, prices, signal, orders["leveraged"]):
        audit[f"leveraged:{slot}"] = "extra_plain_share"
    if not wait:
        return orders, deferred, audit
    cap = _ceiling(signal, closes)
    for name, trades in orders.items():
        lot = book[name]["lots"][slot]
        for order in trades.copy():
            if order["slot"] == slot and _can_wait(lot, order, prices, cap):
                key = f"{name}:{slot}"
                deferred[key] = order
                audit[key] = "deferred"
                trades.remove(order)
    # Prepend reviews oldest first so the most recent sale has first access to depth.
    reviews = sorted(pending.items(), key=lambda item: (slot - item[1]["slot"]) % dual.guard.LOTS, reverse=True)
    for key, old in reviews:
        name, index = key.split(":")
        index = int(index)
        age = (slot - index) % dual.guard.LOTS
        if age not in (1, 2) or index != old["slot"] or not 0 <= index < dual.guard.LOTS:
            raise ValueError("invalid sale review session")
        lot = book[name]["lots"][index]
        if not _can_wait(lot, old, prices, 1):
            raise ValueError("invalid pending sale")
        if not _can_wait(lot, old, prices, cap) or (name == "leveraged" and signal["leveraged_fraction"]):
            orders[name].insert(0, dict(old, when="open"))
            audit[key] = "forced"
        elif age == 1:
            deferred[key] = old
        else:
            fresh = dual.plan(book, index, prices, signal)[name]
            review = _confirm(lot, old, fresh)
            audit[key] = "confirmed" if review else "cancelled"
            if review:
                orders[name].insert(0, review)
    return orders, deferred, audit
