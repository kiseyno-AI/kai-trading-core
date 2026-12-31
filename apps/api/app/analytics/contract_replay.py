"""Offline DART contract controls. These daily proxies cannot reconstruct live agent decisions."""

from __future__ import annotations

from bisect import bisect_right
from collections import Counter
from dataclasses import dataclass, replace
from fractions import Fraction
from statistics import median

from app.analytics.event_intents import (
    _COST_BPS,
    HISTORY_SESSIONS,
    _levels,
    _net_bps,
    _same_scale,
    _tick,
)


@dataclass(frozen=True)
class Contract:
    date: str
    symbol: str
    sales_pct: float
    period_days: float | None


@dataclass(frozen=True)
class Plan:
    stop: int
    target: int
    cost: int
    expected: int


@dataclass(frozen=True)
class Opportunity:
    day: int
    symbol: str
    entry: int
    flags: tuple[str, ...]
    short: Plan | None
    signal: Plan | None


def _calibrate(bars, horizon, stop, target, entry, cost, credit_first):
    samples = []
    for i in range(0, len(bars), horizon):
        first = bars[i]
        if (credit_first and first['low_price'] * entry > first['open_price'] * stop
                and first['high_price'] * entry >= first['open_price'] * target):
            samples.append((target - entry - cost) * 10000 // entry)
        else:
            samples.append(_net_bps(bars[i:i+horizon], stop, target, entry, cost))
    return sum(samples) // len(samples)


def _screen(bars, horizon, first, anchor, entry, extra_bps, short_control):
    if entry > anchor:
        return None
    stop, target = _levels(bars, horizon, anchor, {'first_price': first})
    half = HISTORY_SESSIONS // 2
    if horizon == 3 and short_control == 'median_low':
        lows = [Fraction(min(x['low_price'] for x in bars[i:i+3]), bars[i]['open_price'])
                for i in range(0, half, 3)]
        stop = _tick(anchor * median(lows), up=True)
    spread = entry - _tick(entry - 1, up=False)
    cost = (target * (_COST_BPS + extra_bps) + 9999) // 10000 + spread
    if horizon == 3 and abs(anchor - first) <= spread:
        return None
    if not stop < entry - spread < entry < target or 5 * (target - entry - cost) < 9 * (entry - stop + cost):
        return None
    expected = _calibrate(bars[half:], horizon, stop, target, entry, cost,
                          horizon == 3 and short_control == 'first_target')
    return Plan(stop, target, cost, expected)


def opportunities(contracts, prices, days, extra_bps=0, *, short_control='standard', auction=False):
    """Only past closes, the completed reaction session and next open can affect a proposal."""
    if days != sorted(set(days)) or short_control not in ('standard', 'first_target', 'median_low'):
        raise ValueError('invalid chronology or control')
    events = [(bisect_right(days, c.date), c) for c in contracts]
    counts = Counter((t, c.symbol) for t, c in events)
    for t, contract in events:
        symbol = contract.symbol
        if counts[t, symbol] != 1 or t < HISTORY_SESSIONS or t + 1 >= len(days):
            continue
        series = prices[symbol]
        entry = int(series[t][3]) if auction else int(series[t + 1][0])
        if entry <= 1:
            continue
        previous = 0
        bars = []
        for row in series[t-HISTORY_SESSIONS:t+1]:
            op, hi, lo, cl = map(int, row)
            if (not 0 < lo <= min(op, cl) <= max(op, cl) <= hi or
                    (previous and not _same_scale(previous, lo, hi))):
                break
            bars.append({'open_price': op, 'high_price': hi, 'low_price': lo, 'close_price': cl})
            previous = cl
        if len(bars) != HISTORY_SESSIONS + 1 or not _same_scale(previous, entry, entry):
            continue
        reaction = bars.pop()
        first, anchor = reaction['open_price'], reaction['close_price']
        flags = []
        if anchor > first and 2 * anchor >= reaction['high_price'] + reaction['low_price']:
            flags.append('confirmed')
        if anchor < first and 2 * anchor >= reaction['high_price'] + reaction['low_price']:
            flags.append('recovered')
        if contract.period_days and contract.period_days > 0 and (
            contract.sales_pct * min(1, 365 / contract.period_days) >= 10
        ):
            flags.append('material')
        yield Opportunity(t + 1, symbol, entry, tuple(flags), *(
            _screen(bars, h, first, anchor, entry, extra_bps, short_control) for h in (3, 20)
        ))


def simulate(rows, prices, start, end, strategy, rule, capital, *, bonuses=None, exit_stress_bps=0, auction=False):
    """Independent account. Keep cash idle and never finance an open from a later exit."""
    if rule not in RULES or strategy not in ('short', 'signal') or capital <= 0 or start >= end:
        raise ValueError('invalid replay')
    horizon = 3 if strategy == 'short' else 20
    if not 0 <= exit_stress_bps < 10000:
        raise ValueError('invalid cost stress')

    def sale(units, price):
        return units * price * (10000 - exit_stress_bps) // 10000

    bonuses = bonuses or {}
    locked = []
    entries = {}
    for row in rows:
        plan = getattr(row, strategy)
        if (start <= row.day and row.day + horizon <= end and plan and plan.expected > 0
                and (rule == 'current' or rule in row.flags)):
            entries.setdefault(row.day, []).append((row, plan))

    cash = equity = peak = capital
    drawdown = 0.0
    positions = {}
    adjustments = {}
    totals = Counter()
    for t in range(start, end):
        # Independent 1.5% ceiling per simulation. Concurrent live lanes share risk.
        available = cash
        budget = equity * 15 // 1000
        for symbol, (qty, row, plan, _) in positions.items():
            budget -= qty * (row.entry - plan.stop + plan.cost)
        # Reserve the full marked value of shares that cannot yet be sold.
        budget -= sum(units * max(0, int(prices[code][t-1][3])) for code, units, _ in locked)
        for row, plan in sorted(entries.get(t, []), key=lambda item: item[0].symbol):
            paid = row.entry + plan.cost
            qty = min(min(available, equity * 30 // 100) // paid, budget // (paid - plan.stop))
            if qty < 1 or row.symbol in positions or any(code == row.symbol for code, _, _ in locked):
                continue
            available -= qty * paid
            budget -= qty * (paid - plan.stop)
            if auction:
                # Commit all sizes before the auction. Require a trade through the limit.
                fill = int(prices[row.symbol][t][0])
                if not 0 < fill < row.entry:
                    totals['unfilled'] += 1
                    continue
                row = replace(row, entry=fill)
            cash -= qty * (row.entry + plan.cost)
            prior = int(prices[row.symbol][t - 1][3]) if t > 0 else row.entry
            positions[row.symbol] = (qty, row, plan, prior)
            totals['buys'] += 1
        marked = 0
        for item in locked[:]:
            code, units, listing = item
            if t >= listing and prices[code][t][0] > 0:
                cash += sale(units, int(prices[code][t][0]))
                locked.remove(item)
            else:
                marked += units * max(0, int(prices[code][t][3]))
        for symbol, (qty, row, plan, last) in list(positions.items()):
            op, hi, lo, cl = map(int, prices[symbol][t])
            if (t, symbol) in bonuses and t > row.day:
                factor, last, listing = bonuses[t, symbol]
                adjustments[symbol] = factor, listing
            factor, listing = adjustments.get(symbol, (1, t))
            if not 0 < lo <= min(op, cl) <= max(op, cl) <= hi or not _same_scale(last, lo, hi):
                # Stress a lost or incomparable position at zero. No synthetic recovery.
                proceeds, reason = 0, 'unpriced'
            elif lo * factor <= plan.stop:
                proceeds, reason = min(op, _tick(plan.stop // factor, up=False)), 'stop'
            elif t > row.day and hi * factor >= plan.target:
                proceeds, reason = _tick(plan.target // factor, up=False), 'target'
            elif t - row.day + 1 == horizon:
                proceeds, reason = cl, 'expiry'
            else:
                positions[symbol] = (qty, row, plan, cl)
                marked += qty * factor * cl
                continue
            del positions[symbol]
            adjustments.pop(symbol, None)
            if listing > t and proceeds:
                locked.append((symbol, qty * (factor - 1), listing))
                marked += qty * (factor - 1) * cl
                factor = 1
            cash += sale(qty * factor, proceeds)
            totals[reason] += 1
        equity = cash + marked
        peak = max(peak, equity)
        drawdown = min(drawdown, equity / peak - 1)
    if positions or locked:
        raise ValueError('open positions at cutoff')
    return {
        **{k: totals[k] for k in ('buys', 'target', 'stop', 'expiry', 'unpriced', 'unfilled')},
        'net_pct': round(100 * (cash / capital - 1), 4) if totals['buys'] else None,
        'mdd_pct': round(100 * drawdown, 4) if totals['buys'] else None,
    }


RULES = ('current', 'confirmed', 'recovered', 'material')


def load_inputs(events, quotes):
    """Read the two sealed local projections without loading unrelated stock histories."""
    import sqlite3
    from contextlib import closing

    import numpy as np

    with closing(sqlite3.connect(events.resolve(strict=True).as_uri() + '?mode=ro', uri=True)) as db:
        days = [r[0] for r in db.execute('SELECT date FROM market ORDER BY date')]
        contracts = [Contract(*r) for r in db.execute(
            "SELECT date,symbol,sales_pct,period_days FROM orders_disclosed WHERE source='DART' ORDER BY date,id"
        )]
    index = {day: i for i, day in enumerate(days)}
    prices = {c: np.zeros((len(days), 4), dtype=np.int64) for c in {r.symbol for r in contracts}}
    with closing(sqlite3.connect(quotes.resolve(strict=True).as_uri() + '?mode=ro', uri=True)) as db:
        dates = db.execute("SELECT DISTINCT day FROM prices WHERE series='stock' ORDER BY day")
        if not days or not contracts or len(index) != len(days) or days != [d[0] for d in dates]:
            raise ValueError('incompatible calendar or missing input')
        data = db.execute("""
            SELECT day,symbol,open,high,low,close,volume,usable
            FROM prices WHERE series='stock'
        """)
        for day, code, op, hi, lo, cl, volume, usable in data:
            if code not in prices:
                continue
            i = index[day]
            if prices[code][i, 0] != 0:
                raise ValueError('duplicate price')
            if all(type(x) is int and x > 0 for x in (op, hi, lo, cl, volume)) and usable == 1:
                prices[code][i] = op, hi, lo, cl
            else:
                # Only the open may govern entry. Unverifiable later data gets the loss stress.
                prices[code][i, 0] = op if type(op) is int and op > 0 else -1
    return contracts, prices, days


def bonus_calendar(days):
    # KRX 20240329000348 and 20240415001130, confirmed against 2024-05-17 shares outstanding.
    if '2024-04-16' not in days:
        return {}
    return {(days.index('2024-04-16'), '100840'): (3, 12050, days.index('2024-05-17'))}


def main():
    import json
    from argparse import ArgumentParser
    from pathlib import Path

    cli = ArgumentParser(description=__doc__)
    cli.add_argument('--archive', type=Path, required=True)
    args = cli.parse_args()
    contracts, prices, days = load_inputs(
        args.archive / 'sector-leads-1220/research.sqlite3',
        args.archive / 'verify-1220/prices/combined/historical_prices.sqlite3',
    )
    result = {'kind': 'delayed_daily_contract_proxy', 'executable': False, 'agent_replay': False,
              'events': len(contracts), 'last_session': days[-1], 'capital_per_lane': 4_479_386, 'runs': []}
    bonuses = bonus_calendar(days)
    scenarios = [(cost, 'standard', auction) for auction in (True, False) for cost in (0, 50)]
    for extra, control, auction in scenarios + [(0, 'first_target', False), (0, 'median_low', False)]:
        rows = list(opportunities(contracts, prices, days, extra, short_control=control, auction=auction))
        for label, start, end in [('early', '2015', '2023'), ('later', '2023', '2026'),
                                  ('latest', '2026', '2027'), ('all', '2015', '2027')]:
            first, last = bisect_right(days, start), bisect_right(days, end)
            if first >= last:
                continue
            for lane in (('short', 'signal') if control == 'standard' else ('short',)):
                plans = [getattr(r, lane) for r in rows if first <= r.day and
                         r.day + (3 if lane == 'short' else 20) <= last and getattr(r, lane)]
                for rule in RULES if control == 'standard' else ('current',):
                    for slippage in ((0, 50) if not extra and control == 'standard' else (0,)):
                        stats = simulate(rows, prices, first, last, lane, rule, result['capital_per_lane'],
                                         bonuses=bonuses, exit_stress_bps=slippage, auction=auction)
                        result['runs'].append({
                            'start': days[first], 'end': days[last - 1], 'period': label,
                            'strategy': lane, 'rule': rule, 'calibration': control,
                            'entry': 'precommitted_limit' if auction else 'same_open_proxy',
                            'screen_cost_bps': _COST_BPS + extra, 'extra_exit_bps': slippage,
                            'before_rule_price_pass': len(plans),
                            'before_rule_positive': sum(p.expected > 0 for p in plans), **stats,
                        })
    print(json.dumps(result, allow_nan=False))


if __name__ == '__main__':
    main()
