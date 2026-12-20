"""Independent close-to-next-open KODEX 200 accounts, denominated in units of initial NAV."""
from __future__ import annotations

from math import isfinite

import numpy as np

from .text_paper import settle

_RULES = {
    'hold': ('hold', 1), 'hold5': ('hold', 5), 'hold20': ('hold', 20),
    'trend5': ('trend', 5), 'trend20': ('trend', 20),
    'breadth20': ('breadth', 20), 'regime5': ('regime', 5),
}
_BUY = 1.0015 * 1.00003505814
_SELL = .9985 * .99796654028


def accounts():
    return {key: {'sleeves': [[1. / period, 0.] for _ in range(period)],
                  'peak': 1., 'nav': 1., 'mdd': 0., 'drawdown': 0.}
            for key, (_, period) in _RULES.items()}


def mark(book, session, signals, opening, close):
    """Fill only the due sleeve. Without a timely plan, keep previous cash and shares."""
    if not all(isfinite(price) and price > 0 for price in (opening, close)):
        raise ValueError('missing ETF price')
    for key, (rule, period) in _RULES.items():
        account = book[key]
        sleeves = account['sleeves']
        i = session % period
        account['weight'] = None
        if signals is not None and (rule != 'hold' or sleeves[i][1] == 0):
            weight = 1. if rule == 'hold' else signals[rule]
            _, cash, units = settle(*sleeves[i], weight, opening, np.array([close]),
                                    np.array([]), np.empty((1, 0)), np.array([]), _BUY, _SELL, final=False)
            sleeves[i] = [float(cash), float(units)]
            account['weight'] = weight
        nav = sum(c + u * close for c, u in sleeves)
        if not isfinite(nav) or nav <= 0:
            raise ValueError('invalid account value')
        account['nav'] = nav
        account['peak'] = max(account['peak'], nav)
        account['drawdown'] = nav / account['peak'] - 1
        account['mdd'] = min(account['mdd'], account['drawdown'])


def targets(index, above, lead, semis, history):
    """Use the original 2011-22 breadth quartiles and completed-year regime samples."""
    if (len(index) != 201 or not all(isfinite(v) and v > 0 for v in index)
            or not 0 <= above <= 1 or not -1 <= lead <= 1 or not isfinite(semis)):
        raise ValueError('incomplete market signal')

    def trend(prices):
        return .5 + .25 * sum(prices[-1] >= np.mean(prices[-n:]) for n in (60, 200))

    lag = trend(index[:-1])
    current = trend(index)
    floor = float(np.quantile(history['semis'], .25))
    ceiling = float(np.quantile(history['lead'], .75))
    if not isfinite(floor) or not isfinite(ceiling):
        raise ValueError('missing historical thresholds')
    regime = current
    if (current == 1. and semis <= floor) or (current == .5 and lead >= ceiling):
        regime = .75
    step = -.25 if above <= .32055378061767836 else .25 if above >= .5871743486973948 else 0.
    return {'trend': float(lag), 'breadth': float(min(1., lag + step)), 'regime': float(regime),
            'current': float(current), 'lead': lead, 'semis': semis, 'above': above,
            'lead_q75': ceiling, 'semis_q25': floor}


def participation(rows, *, minimum=350):
    """Match the archived study's continuous, non-flat, same-board price windows."""
    if len(rows) != 61:
        raise ValueError('incomplete breadth history')
    above = count = 0
    board_returns = []
    for board in ('KOSDAQ', 'KOSPI'):
        codes = [s for s in rows[-1] if s.startswith(board + '-')]
        px = np.array([[row.get(s, np.nan) for s in codes] for row in rows], dtype=np.float32)
        with np.errstate(invalid='ignore', divide='ignore'):
            returns = px[1:] / px[:-1] - 1.
        valid = (px[1:] > 0) & (np.abs(returns) <= .305)
        short = valid[-20:].all(0) & (returns[-20:] != 0).any(0)
        if short.sum() < minimum:
            raise ValueError('incomplete board')
        board_returns.append(float(np.mean(px[-1, short] > px[-21, short])))
        long = valid.all(0) & (returns != 0).any(0)
        count += int(long.sum())
        above += int((px[-1, long] > px[-60:, long].mean(0, dtype=float)).sum())
    if count < minimum:
        raise ValueError('incomplete breadth')
    return above / count, board_returns[0] - board_returns[1]
