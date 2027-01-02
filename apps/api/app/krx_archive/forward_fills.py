"""One-shot paper limits against consecutive KRX books, with no assumed replenishment."""

from datetime import datetime

from . import dual_account

SYMBOLS = ("069500", "122630", "114260")
# A displayed bid or ask already includes the spread. No OHLC slippage surcharge.
_BUY = 1.00003505814
_SELL = 0.99996654028
# Confirm the leveraged exit before selling its collateral. Require proceeds before
# entering and confirmed ordinary shares before buying leverage.
_STAGES = (("bid", (1,)), ("bid", (0, 2)), ("ask", (0, 2)), ("ask", (1,)))


def required_samples(arms, orders, window):
    """Use a common sampling schedule for all arms, skipping irrelevant sides."""
    needed = set()
    for key, arm in arms.items():
        for name, targets in orders[key].items():
            for order in targets:
                if order["when"] != window:
                    continue
                lot = arm["book"][name]["lots"][order["slot"]]
                for stage, (side, instruments) in enumerate(_STAGES):
                    direction = 1 if side == "ask" else -1
                    if any((order["shares"][i] - lot[i + 1]) * direction > 0 for i in instruments):
                        needed.update((stage, stage + 1))
    return needed


def _successor(first, last):
    if "error" in first or "error" in last:
        return False
    stamp = datetime.fromisoformat
    return stamp(first["received"]) < stamp(last["observed"]) <= stamp(last["received"])


def _supported(lots, slot, i, row):
    stock, lev = row[SYMBOLS[0]]["bid"], row[SYMBOLS[1]]["ask"]
    deficit = dual_account._deficit(lots, slot, (stock, lev, 0), 1)
    held, units = lots[slot][1:3]
    room = held * stock - units * lev - deficit
    return max(0, room // (stock if i == 0 else lev))


def _intent(lots, order, i, side, row):
    slot = order["slot"]
    lot = lots[slot]
    goal = order["shares"]
    symbol = SYMBOLS[i]
    buy = side == "ask"
    wanted = (goal[i] - lot[i + 1]) * (1 if buy else -1)
    if wanted <= 0:
        return None
    leg = {"slot": slot, "symbol": symbol, "side": side, "wanted": wanted, "filled": 0, "fee": 0}
    if (lot[2] > goal[1] and i != 1) or (
        buy and (any(q > n for q, n in zip(lot[1:4], goal, strict=True)) or (i == 1 and lot[1] < goal[0]))
    ):
        return dict(leg, status="blocked")
    support = (i == 1 and buy) or (i == 0 and not buy and any(other[2] for other in lots))
    required = SYMBOLS[:2] if support else [symbol]
    if any("error" in row[s] for s in required):
        return dict(leg, status="missing")
    limit = row[symbol][side]
    allowed = wanted
    if buy:
        allowed = min(allowed, int(lot[0] / (limit * _BUY)))
    if support:
        allowed = min(allowed, _supported(lots, slot, i, row))
    if not allowed:
        return dict(leg, status="blocked")
    # Reserve same-stage cash and collateral at the limit, even for a miss.
    # No proceeds or newly purchased collateral are spendable in this snapshot.
    if buy:
        lot[0] -= allowed * limit * _BUY
    if support:
        lot[i + 1] += allowed if buy else -allowed
    return dict(leg, allowed=allowed, limit=limit, support=support, status="pending")


def _fill(lots, leg, i, first, last, depth):
    symbol, side, slot = leg["symbol"], leg["side"], leg["slot"]
    buy = side == "ask"
    required = SYMBOLS[:2] if leg["support"] else [symbol]
    if not all(_successor(first[s], last[s]) for s in required):
        return dict(leg, status="missing")
    price, limit = last[symbol][side], leg["limit"]
    if price > limit if buy else price < limit:
        return dict(leg, status="moved")
    remaining = depth.setdefault(symbol, min(first[symbol][side + "_size"], last[symbol][side + "_size"]))
    qty = min(leg["allowed"], remaining)
    status = "filled" if qty == leg["allowed"] else "partial" if qty else "empty"
    if leg["support"]:
        possible = _supported(lots, slot, i, last)
        if possible < qty:
            qty, status = possible, "support"
    depth[symbol] -= qty
    lot = lots[slot]
    gross = qty * price
    lot[0] += -gross * _BUY if buy else gross * _SELL
    lot[i + 1] += qty if buy else -qty
    if i == 1 and lot[2]:
        lot[4] = 0.5
    return dict(leg, filled=qty, price=price, fee=gross * (_BUY - 1 if buy else 1 - _SELL), status=status)


def match(book, orders, window, samples):
    """Apply a frozen window once. Each experimental arm has an independent book."""
    dual_account.validate(book)
    chosen = [
        (name, order) for name in ("plain", "leveraged") for order in orders[name] if order["when"] == window
    ]
    legs = []
    for stage, (side, instruments) in enumerate(_STAGES):
        initial, final = samples[stage : stage + 2]
        reserved = {k: [lot.copy() for lot in v["lots"]] for k, v in book.items()}
        intents = []
        for name, order in chosen:
            for i in instruments:
                leg = _intent(reserved[name], order, i, side, initial)
                if leg:
                    intents.append((name, i, leg))
        depth = {}
        for name, i, leg in intents:
            if leg["status"] == "pending":
                leg = _fill(book[name]["lots"], leg, i, initial, final, depth)
            legs.append(dict(leg, model=name))
    for name, order in chosen:
        lot = book[name]["lots"][order["slot"]]
        if lot[1:4] == order["shares"]:
            lot[4] = order["fraction"]
    dual_account.validate(book)
    known = [leg for leg in legs if leg["status"] != "missing"]
    return {
        "legs": legs,
        "fees": sum(leg["fee"] for leg in legs),
        "missing": len(known) != len(legs),
        "unfilled": sum(leg.get("allowed", 0) - leg["filled"] for leg in known),
        "blocked": sum(leg["wanted"] - leg.get("allowed", 0) for leg in known),
    }
