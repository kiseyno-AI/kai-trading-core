"""Offline daily horizon controls on an already frozen, time-matched filing cohort."""

from collections import defaultdict
from dataclasses import dataclass
from math import ceil, floor

from app.analytics.event_intents import _same_scale
from app.analytics.numeric_costs import (
    BUY_COMMISSION_PCT,
    REFERENCE,
    SELL_COMMISSION_PCT,
    SELL_TAX_PCT,
)


@dataclass(frozen=True)
class Verdict:
    symbol: str
    reaction_day: int
    supported: bool
    positive: bool
    positive_with_news: bool | None


def compare(rows, prices, strategy, *, start, end, capital, extra_bps=0):
    """Compare identical names and calendars. No history gate, stop or target in this diagnostic."""
    rows = list(rows)
    if (strategy not in ('short', 'signal') or not rows or type(capital) is not int or capital < 1
            or not 0 <= extra_bps <= 1000 or not 0 < start < end):
        raise ValueError('invalid experiment')
    horizon = {'short': 3, 'signal': 20}[strategy]
    news = rows[0].positive_with_news is not None
    seen = set()
    for row in rows:
        identity = row.symbol, row.reaction_day
        if (identity in seen or type(row.reaction_day) is not int or row.reaction_day + 1 < start
                or row.reaction_day + horizon >= end or row.symbol not in prices
                or len(prices[row.symbol]) < end or int(prices[row.symbol][row.reaction_day][3]) <= 0
                or type(row.supported) is not bool or type(row.positive) is not bool
                or (type(row.positive_with_news) is not bool if news else row.positive_with_news is not None)
                or (not row.supported and (row.positive or row.positive_with_news))):
            raise ValueError('invalid, duplicate, unpaired or incomplete event')
        seen.add(identity)
    buy = (1 + BUY_COMMISSION_PCT / 100) * (1 + (REFERENCE.buy_slippage_bps + extra_bps) / 10000)
    sell = (1 - (SELL_COMMISSION_PCT + SELL_TAX_PCT) / 100) * (1 - (REFERENCE.sell_slippage_bps + extra_bps) / 10000)
    grouped = defaultdict(list)
    for row in rows:
        for arm, take in zip('ABCD', (True, row.supported, row.positive, row.positive_with_news), strict=True):
            if take:
                grouped[arm, row.reaction_day + 1].append(row.symbol)
    result = {}
    for arm in ('ABCD' if news else 'ABC'):
        cash = equity = peak = capital
        held = {}
        buys = losses = wins = unpriced = missed = 0
        drawdown = 0
        for day in range(start, end):
            slot = equity // 10
            # Reserve the maximum comparable gap before observing any auction prints.
            available = cash
            orders = []
            for code in sorted(grouped[arm, day]):
                if code in held or len(held) + len(orders) >= 10:
                    missed += 1
                    continue
                prior = int(prices[code][day-1][3])
                limit = prior * 1305 // 1000
                qty = min(floor(slot / (prior * buy)), floor(available / (limit * buy)))
                if qty <= 0:
                    missed += 1
                    continue
                orders.append((code, qty, limit))
                available -= ceil(qty * limit * buy)
            for code, qty, limit in orders:
                opening = int(prices[code][day][0])
                paid = ceil(qty * opening * buy)
                if not 0 < opening <= limit:
                    missed += 1
                    continue
                held[code] = (day + horizon - 1, qty, paid)
                cash -= paid
                buys += 1
            marked = 0
            for code, (due, qty, paid) in list(held.items()):
                op, hi, lo, close = map(int, prices[code][day])
                prior = int(prices[code][day-1][3])
                valid = 0 < lo <= min(op, close) <= max(op, close) <= hi and _same_scale(prior, lo, hi)
                # Value at net liquidation. Never discard a missing post-entry bar.
                value = floor(qty * close * sell) if valid else 0
                if valid and day < due:
                    marked += value
                    continue
                del held[code]
                unpriced += int(not valid)
                wins += int(value > paid)
                losses += int(value < paid)
                cash += value
            equity = cash + marked
            peak = max(peak, equity)
            drawdown = min(drawdown, equity / peak - 1)
        result[arm] = {
            'buys': buys, 'wins': wins, 'losses': losses, 'unpriced': unpriced, 'missed': missed,
            'net_pct': round(100 * (cash / capital - 1), 4) if buys else None,
            'mdd_pct': round(100 * drawdown, 4) if buys else None,
        }
    return result
