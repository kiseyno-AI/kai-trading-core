"""Research-only comparison of stock, ETF, cash and tail-risk sleeves."""
from __future__ import annotations

import csv
import itertools
import json
from datetime import date
from pathlib import Path

import numpy as np

from .text_panel import asof_series
from .text_paper import choose, forecast_windows, outcomes, settle


def _stocks(root, name):
    by_date: dict[str, dict[str, tuple[float, ...]]] = {}
    with (root / f'{name}.csv').open(encoding='utf-8', newline='') as f:
        rows = csv.reader(f)
        if next(rows) != ['day', 'symbol', 'n', 'risk', 'direction', 'contract', 'financing', 'pledge']:
            raise ValueError('invalid event features')
        for day, code, *values in rows:
            by_date.setdefault(day, {})[code] = tuple(map(float, values))
    return by_date


_GLOBAL = ('GPRD_ACT', 'GPRD_THREAT', 'TPUD')


def shock_vector(values, lagged, theme):
    """A coverage change alone must not become a predictor of market direction."""
    residuals = []
    for key in _GLOBAL:
        now, past = values.get(key), lagged.get(key)
        residuals.append(0. if now is None or past is None else np.clip((now - past) / 200., -4., 4.))
    for horizon in (7, 30):
        for label in ('market_risk', 'market_relief'):
            change = theme.get(f'{label}_{horizon}d')
            residuals.append(0. if change is None else change)
    return residuals


def mixed_features(root, data, variant):
    """Reconstructed releases and locally timestamped news run in separate trials."""
    if variant not in ('observed', 'vintage', 'revised'):
        raise ValueError('unknown information set')
    live = variant == 'observed'
    filings = _stocks(root, 'confirmed' if live else 'filing')
    news = _stocks(root, 'observed' if live else 'public')
    market = json.loads((root / ('market.json' if live else 'extended.json')).read_text())
    series = {}
    if not live:
        path = 'all_vintage.csv' if variant == 'vintage' else 'all_series.csv'
        with (root / 'global' / path).open(encoding='utf-8', newline='') as f:
            series = asof_series(csv.DictReader(f), list(map(date.fromisoformat, data['days'])), _GLOBAL)
    symbols = [s.split('-')[-1] for s in data['codes']]
    extra = []
    for i, t in enumerate(data['t']):
        day = data['days'][t + 1]
        a, b = data['offsets'][i:i + 2]
        codes = [symbols[j] for j in data['symbol'][a:b]]
        parts = []
        for source in (filings, news):
            section = source.get(day, {})
            parts.append(np.array([section.get(c, (0.,) * 6) for c in codes]))
        window = [series.get(date.fromisoformat(v), {}) for v in data['days'][t - 19:t + 2]]
        reference = {k: window[0][k] for k in _GLOBAL if all(row.get(k) is not None for row in window)}
        theme = market.get(day, {})
        global_values = shock_vector(window[-1], reference, theme)
        groups = data['names'][data['sector'][a:b]]
        for key in ('pressure_', 'opportunity_'):
            parts.append(np.array([theme.get(key + g + '_7d') or 0. for g in groups]))
        parts.append(np.broadcast_to(global_values, (b - a, len(global_values))))
        extra.append(np.column_stack(parts))
    return np.column_stack((data['x'], np.concatenate(extra)))


def _period(data, t, j, forecast, policy, slippage, recover, state, final, *, blocked=None):
    alpha, risk, index_forecast = forecast
    buy = (1 + slippage / 10000) * 1.00003505814
    sell = (1 - slippage / 10000) * .99796654028
    history = data['ic'][t - 200:t]
    size = .50 + .25 * sum(history[-1] >= history[-n:].mean() for n in (60, 200))
    ids, w, total = choose(policy, alpha, risk, size, sell / buy, index_forecast, blocked=blocked)
    symbols = j[ids]
    entry = data['opened'][t + 1, symbols]
    stop = t + data['horizon'] + 1
    marks = data['closed'][t + 1:stop, symbols]
    check = outcomes(data['closed'][t, symbols], entry, marks)
    total -= w[~check.entered].sum()
    replacement = entry * buy / sell if recover else 0.
    marks = np.where(check.valid, marks, replacement)
    keep = check.entered
    path, cash, units = settle(state[0], state[1], max(0., total), data['ko'][t + 1], data['kc'][t + 1:stop],
                               entry[keep], marks[:, keep], w[keep], buy, sell, final=final)
    return path, (cash, units), int(keep.sum()), int((keep & ~check.valid[-1]).sum())


def simulate(data, *, first, last, minimum, slippages=(15, 35, 65), blocked=None):
    """Produce comparable staggered schedules without selecting a best start date."""
    h = data['horizon']
    days = data['days']
    indices = {t: data['symbol'][a:b] for t, a, b in
               zip(data['t'], data['offsets'][:-1], data['offsets'][1:], strict=True)}
    masks = {}
    if blocked is not None:
        if blocked.shape != data['symbol'].shape or blocked.dtype != np.bool_:
            raise ValueError('expected one veto flag per candidate')
        masks = {t: blocked[a:b] for t, a, b in
                 zip(data['t'], data['offsets'][:-1], data['offsets'][1:], strict=True)}
    predictions = {t: pred for t, *pred in forecast_windows(data, h, minimum=minimum)
                   if days[t + 1] >= first and t + h < len(days) and days[t + h] <= last}
    dates = np.array(list(predictions))
    if (len(dates) < h or not (np.diff(dates) == 1).all()
            or days[dates[0] + 1] != first or days[dates[-1] + h] != last):
        raise ValueError('incomplete experiment calendar')
    rows = []
    for phase in range(h):
        times = dates[phase::h]
        start, end = times[0] + 1, times[-1] + h
        for slip in slippages:
            for policy in ('hold', 'trend', 'cash', 'hybrid', 'hedged'):
                for recover in ((False, True) if slip == 15 and policy not in ('hold', 'trend') else (False,)):
                    fills = lost = 0
                    if policy == 'hold':
                        values = data['kc'][start:end + 1] / (data['ko'][start] * (1 + slip / 10000) * 1.00003505814)
                        values[-1] *= (1 - slip / 10000) * .99796654028
                        nav = np.r_[1., values]
                    else:
                        state = (1., 0.)
                        paths = []
                        for t in times:
                            path, state, count, failed = _period(
                                data, t, indices[t], predictions[t], policy, slip, recover, state, t == times[-1],
                                blocked=masks.get(t))
                            fills += count
                            lost += failed
                            paths.append(path)
                        nav = np.r_[1., np.concatenate(paths)]
                    if len(nav) != end - start + 2 or not np.isfinite(nav).all() or min(nav) < -1e-9:
                        raise ValueError('invalid paper portfolio')
                    rows.append({'policy': policy, 'phase': phase, 'bps': slip, 'recovery': recover,
                                     'first': str(days[start]), 'last': str(days[end]), 'fills': fills, 'lost': lost,
                                     'net': 100 * (nav[-1] - 1),
                                     'mdd': 100 * (np.min(nav / np.maximum.accumulate(nav)) - 1)})
    return rows, predictions


def load_panel(bundle, horizon):
    """Validate the packed price panel before allowing any experiment."""
    keys = {'days', 'codes', 't', 'offsets', 'sector', 'names', 'symbol', 'x',
            'opened', 'closed', 'ic', 'io', 'kc', 'ko'}
    if not keys.issubset(bundle) or horizon not in (5, 20):
        raise ValueError('incomplete paper panel')
    d = {k: bundle[k] for k in keys}
    n, m = len(d['days']), len(d['codes'])
    t, idx, j = d['t'], d['offsets'], d['symbol']
    if (len(set(d['codes'])) != m or not np.all(d['days'][1:] > d['days'][:-1])
            or not len(t) or t[0] < 200 or t[-1] >= n - 1 or not (np.diff(t) > 0).all()
            or len(idx) != len(t) + 1 or idx[0] != 0 or idx[-1] != len(j)
            or not (np.diff(idx) > 0).all() or min(j) < 0 or max(j) >= m
            or d['x'].ndim != 2 or len(d['x']) != len(j) or d['x'].shape[1] < 8
            or not np.isfinite(d['x']).all() or not (d['x'][:, 0] == 1).all()
            or len(d['sector']) != len(j) or min(d['sector']) < 0 or max(d['sector']) >= len(d['names'])):
        raise ValueError('invalid paper panel')
    for a, b in itertools.pairwise(idx):
        if len(np.unique(j[a:b])) != b - a:
            raise ValueError('duplicate symbol in daily panel')
    for key in ('opened', 'closed'):
        d[key] = d[key].astype(float)
        if d[key].shape != (n, m):
            raise ValueError('inconsistent prices')
    for key in ('ic', 'io', 'kc', 'ko'):
        if d[key].shape != (n,):
            raise ValueError('inconsistent index dates')
        if key in ('ic', 'io') and not (np.isfinite(d[key]) & (d[key] > 0)).all():
            raise ValueError('invalid index data')
    d['horizon'] = horizon
    return d


def main():
    import argparse

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('root', type=Path)
    parser.add_argument('--variant', required=True, choices=('base', 'observed', 'vintage', 'revised'))
    parser.add_argument('--horizon', type=int, choices=(5, 20), required=True)
    parser.add_argument('--train-from', required=True, type=date.fromisoformat)
    parser.add_argument('--first', type=date.fromisoformat, required=True)
    parser.add_argument('--last', type=date.fromisoformat, required=True)
    args = parser.parse_args()
    with np.load(args.root / 'research.npz', allow_pickle=False) as bundle:
        data = load_panel(bundle, args.horizon)
    start = np.searchsorted(data['days'][data['t']], args.train_from.isoformat())
    offset = data['offsets'][start]
    data['t'] = data['t'][start:]
    data['offsets'] = data['offsets'][start:] - offset
    for k in ('symbol', 'x', 'sector'):
        data[k] = data[k][offset:]
    if not len(data['t']) or not args.train_from < args.first < args.last:
        parser.error('invalid replay dates')
    if args.variant != 'base':
        data['x'] = mixed_features(args.root, data, args.variant)
    rows, _ = simulate(data, first=args.first.isoformat(), last=args.last.isoformat(),
                       minimum=252 if args.horizon == 20 else 20)
    print(json.dumps(rows, allow_nan=False))


if __name__ == '__main__':
    main()
