"""Independent walk-forward experiments. No portfolio, order or agent API access."""
from __future__ import annotations

from collections import deque

import numpy as np


class RollingModel:
    """Equal-weight sessions, separate return and tail targets, strictly mature labels."""

    def __init__(self, horizon: int, minimum: int = 252):
        if not 0 < horizon < 756 or minimum < 1:
            raise ValueError('invalid training window')
        self.horizon = horizon
        self.minimum = minimum
        self.pending: deque[tuple[int, list]] = deque()
        self.confirmed: deque[tuple[int, list]] = deque()
        self.last = -1
        self.totals = [[0., 0., 0], [0., 0., 0]]

    def observe(self, t: int, x, excess, downside):
        if t <= self.last or not np.isfinite(x).all() or np.isinf(downside).any():
            raise ValueError('invalid training session')
        self.last = t
        # An unavailable exit is a tail event. Do not give it a made-up return.
        stats = []
        for y in (np.clip(excess, -.4, .4), downside):
            ok = np.isfinite(y)
            if not ok.any():
                stats.append((0., 0., 0))
                continue
            a = x[ok]
            stats.append((a.T @ a / len(a), a.T @ y[ok] / len(a), 1))
        self.pending.append((t, stats))

    def _accumulate(self, stats, sign):
        for total, (gram, rhs, count) in zip(self.totals, stats, strict=True):
            total[0] = total[0] + sign * gram
            total[1] = total[1] + sign * rhs
            total[2] += sign * count

    def predict(self, t: int, x):
        if t <= self.last:
            raise ValueError('predict before observing this session')
        while self.pending and self.pending[0][0] + self.horizon < t:
            self.confirmed.append(self.pending.popleft())
            self._accumulate(self.confirmed[-1][1], 1)
        while self.confirmed and self.confirmed[0][0] < t - 756:
            self._accumulate(self.confirmed.popleft()[1], -1)
        fits = []
        for gram, rhs, count in self.totals:
            if count < self.minimum:
                return None
            ridge = np.eye(x.shape[1]) * (.01 * count)
            ridge[0, 0] = 0.
            fits.append(x @ np.linalg.solve(gram + ridge, rhs))
        return fits[0], np.clip(fits[1], 0., 1.)


def settle(cash, units, exposure, etf_open, etf_marks, entries, marks, weights,
           buy, sell, *, final):
    """Positions cover one interval. Roll ETF shares and liquidate stocks at expiry."""
    if not (0 <= exposure <= 1 and (weights >= 0).all() and weights.sum() <= exposure + 1e-9
            and etf_open > 0 and np.isfinite(etf_marks).all() and (etf_marks > 0).all()
            and (entries > 0).all() and np.isfinite(marks).all() and (marks >= 0).all()
            and 0 < sell <= 1 <= buy):
        raise ValueError('invalid paper allocation')
    capital = cash + units * etf_open
    target = max(0., exposure - weights.sum()) * capital / (etf_open * buy)
    delta = target - units
    cash -= delta * etf_open * (buy if delta > 0 else sell)
    # Scale stock buys if liquidating part of an ETF position incurred costs.
    budget = min(capital, max(0., cash) / weights.sum()) if weights.sum() else 0.
    stock_units = weights * budget / (entries * buy)
    cash -= stock_units @ entries * buy
    if cash < -1e-8 * capital:
        raise ArithmeticError('paper overdraft')
    path = cash + target * etf_marks + marks @ stock_units
    cash += marks[-1] @ stock_units * sell
    if final:
        cash += target * etf_marks[-1] * sell
        target = 0.
    path[-1] = cash + target * etf_marks[-1]
    return path, cash, target


def choose(strategy, forecast, risk, exposure, friction, index_forecast, *, blocked=None):
    if strategy not in {'cash', 'hybrid', 'hedged', 'trend'}:
        raise ValueError('unknown paper policy')
    if (forecast.shape != risk.shape or not np.isfinite(forecast).all()
            or not np.isfinite(index_forecast) or not np.isfinite(risk).all()):
        raise ValueError('invalid forecast')
    valid = (1 + index_forecast + forecast) * friction > 1 + index_forecast
    ids = np.argsort(-forecast, kind='stable')
    ids = ids[valid[ids]][:15] if strategy != 'trend' else ids[:0]
    weights = np.full(len(ids), exposure / 15)
    if strategy == 'cash':
        exposure = weights.sum()
    if strategy == 'hedged' and len(ids):
        haircut = weights * np.maximum(risk[ids] - risk.mean(), 0.)
        weights -= haircut
        exposure -= haircut.sum()
    if blocked is not None:
        if blocked.shape != forecast.shape or blocked.dtype != np.bool_:
            raise ValueError('invalid veto mask')
        # Freeze the original allocation. A veto neither promotes rank 16 nor buys more ETF.
        veto = blocked[ids]
        exposure = max(0., exposure - weights[veto].sum())
        ids, weights = ids[~veto], weights[~veto]
    return ids, weights, exposure


def outcomes(previous, entries, marks):
    """Freeze invalid entry slots in cash. Broken paths stay impaired through expiry."""
    from types import SimpleNamespace

    entered = (entries >= .695 * previous) & (entries < 1.295 * previous)
    with np.errstate(all='ignore'):
        change = marks / np.vstack([previous, marks[:-1]]) - 1
        valid = np.logical_and.accumulate(np.isfinite(change) & (abs(change) <= .305), axis=0)
        valid[-1] &= change[-1] > -.295
        returns = np.where(entered & valid[-1], marks[-1] / entries - 1, np.nan)
    tail = entered & (~valid[-1] | (marks <= .9 * entries).any(axis=0))
    return SimpleNamespace(entered=entered, valid=valid, returns=returns, tail=tail)


def forecast_windows(data, horizon, *, minimum=252):
    """Consume packed, chronological cross-sections. First eight columns are market-only."""
    model = RollingModel(horizon, minimum)
    market = RollingModel(horizon, minimum)
    for i, t in enumerate(data['t']):
        a, b = data['offsets'][i:i + 2]
        x = data['x'][a:b]
        index_x = x[:1, :8]
        pred = model.predict(t, x)
        market_pred = market.predict(t, index_x)
        if pred is not None and market_pred is not None:
            yield t, *pred, float(market_pred[0][0])
        end = t + horizon
        if end >= len(data['closed']):
            continue
        j = data['symbol'][a:b]
        marks = data['closed'][t + 1:end + 1, j]
        sample = outcomes(data['closed'][t, j], data['opened'][t + 1, j], marks)
        index = data['ic'][end] / data['io'][t + 1] - 1
        model.observe(t, x, sample.returns - index, np.where(sample.entered, sample.tail, np.nan))
        market.observe(t, index_x, np.array([np.clip(index, -.3, .3)]), np.zeros(1))
