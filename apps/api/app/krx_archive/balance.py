"""Close signals and cost-aware two-ETF paper portfolios. No broker or DB access."""
from __future__ import annotations

import math
from statistics import fmean, stdev

from .forward_etf import _BUY, _SELL

RISK = {'A': .08, 'B': .06, 'C': .04}


def allocation(history):
    """Rows end at the signal close, in index, breadth target, regime target order."""
    if len(history) < 200:
        raise ValueError('short price window')
    prices, breadth, regime = zip(*history[-200:], strict=True)
    if (not all(math.isfinite(x) and x > 0 for x in prices)
            or not all(0 <= x <= 1 for x in (*breadth[-20:], *regime[-5:]))):
        raise ValueError('invalid market inputs')
    changes = [b / a - 1 for a, b in zip(prices[-61:-1], prices[-60:], strict=True)]
    vol = max(.1, max(stdev(changes[-20:]), stdev(changes)) * math.sqrt(252))
    p, r = fmean(breadth[-20:]), fmean(regime[-5:])
    bullish = prices[-1] >= fmean(prices)
    score = max(0., p + r - 1.) if bullish else 0.
    return {'breadth20': p, 'regime5': r, 'vol': vol, 'above_ma200': bullish,
            'weights': {key: score * min(.3, risk / vol) for key, risk in RISK.items()}}


def accounts():
    return {name: {'cash': 1., 'equity': 0., 'cd': 0., 'peak': 1., 'mdd_pct': 0.} for name in RISK}


def settle_day(book, weights, opening, closing):
    """Rebalance changed holdings at the open, then mark all three at the close."""
    if not all(math.isfinite(x) and x > 0 for x in (*opening, *closing)):
        raise ValueError('bad price')
    if weights is not None and (weights.keys() != RISK.keys() or not all(0 <= x <= .3 for x in weights.values())):
        raise ValueError('invalid weights')
    results = {}
    pending = {name: book[name].copy() for name in RISK}
    for name, a in pending.items():
        if weights is not None:
            w = weights[name]
            stock, cd = a['equity'] * opening[0], a['cd'] * opening[1]
            if a['cash']:
                total = a['cash'] / _BUY
            else:
                # The asset being sold funds the other leg, including both fees.
                buy, sell = (_BUY, _SELL) if stock < (stock + cd) * w else (_SELL, _BUY)
                total = (stock * buy + cd * sell) / (w * buy + (1 - w) * sell)
            a.update(cash=0., equity=total * w / opening[0], cd=total * (1 - w) / opening[1])
        stock_value = a['equity'] * closing[0]
        nav = a['cash'] + stock_value + a['cd'] * closing[1]
        if not math.isfinite(nav) or nav <= 0:
            raise ValueError('invalid portfolio')
        a['peak'] = max(nav, a['peak'])
        a['mdd_pct'] = min(a['mdd_pct'], (nav / a['peak'] - 1) * 100)
        results[name] = {'nav': nav, 'return_pct': (nav - 1) * 100, 'stock_pct': stock_value / nav * 100,
                         'mdd_pct': a['mdd_pct']}
    book.update(pending)
    return results
