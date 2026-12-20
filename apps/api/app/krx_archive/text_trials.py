"""Point-in-time inputs for isolated sector and disclosure replays."""
from __future__ import annotations

from bisect import bisect_right
from datetime import date
from itertools import pairwise
from math import isfinite

import numpy as np


def event_strength(days, notices):
    """Keep separate five-session peak magnitudes, starting after publication.

    Amounts in KRW and ratios in percentage points. Zero means no contribution
    on that axis, never an estimate of the issuer's revenue or shares.
    """
    if not len(days) or list(days) != sorted(set(days)) or any(date.fromisoformat(d).isoformat() != d for d in days):
        raise ValueError('expected ordered ISO sessions')
    result: dict[str, dict[str, tuple[float, ...]]] = {day: {} for day in days}
    for row in notices:
        code, published = row['symbol'], date.fromisoformat(row['date']).isoformat()
        values = tuple(float(row.get(k) or 0.) for k in ('amount_krw', 'sales_pct', 'dilution_pct'))
        if (len(code) != 6 or not code.isascii() or not code.isalnum()
                or not all(isfinite(v) and v >= 0 for v in values) or not any(values)):
            raise ValueError('invalid company event')
        if published < days[0]:
            continue
        start = bisect_right(days, published)
        for age, day in enumerate(days[start:start + 5]):
            past = result[day].get(code, (0., 0., 0.))
            result[day][code] = tuple(max(old, new * .75 ** age)
                                      for old, new in zip(past, values, strict=True))
    return result


def sector_shocks(groups, changes, group_count):
    """Interact release changes with sector membership within one cross-section."""
    if (groups.ndim != 1 or not len(groups) or groups.dtype.kind not in 'iu'
            or groups.min() < 0 or groups.max() >= group_count
            or np.ndim(changes) != 1 or not np.isfinite(changes).all()):
        raise ValueError('invalid sector snapshot')
    exposure = np.eye(group_count)[groups]
    exposure -= exposure.mean(axis=0)
    return (exposure[:, :, None] * changes).reshape(len(groups), -1)


def company_inputs(data, contracts, equity):
    """Align contract value, sales share and three separate ownership dilution stages."""
    stages: dict[str, list[dict]] = {'plan': [], 'potential': [], 'claim': []}
    for row in equity:
        if row['kind'] not in {'paid_plan', 'cb_claim', 'bw_claim', 'cb_potential', 'bw_potential'}:
            raise ValueError('unsupported issuance event')
        stage = row['kind'].split('_')[-1]
        new_to_old = float(row['dilution_pct'])
        if not isfinite(new_to_old) or new_to_old <= 0:
            raise ValueError('invalid new shares ratio')
        stages[stage].append(dict(row, dilution_pct=100 * (new_to_old / (100 + new_to_old))))
    sales = event_strength(data['days'], contracts)
    pools = [event_strength(data['days'], rows) for rows in stages.values()]
    symbols = [code.split('-')[-1] for code in data['codes']]
    out = np.zeros((len(data['symbol']), 5))
    zero = (0., 0., 0.)
    for i, t in enumerate(data['t']):
        day = data['days'][t + 1]
        a, b = data['offsets'][i:i + 2]
        for j in range(a, b):
            code = symbols[data['symbol'][j]]
            out[j, :2] = sales[day].get(code, zero)[:2]
            for k, pool in enumerate(pools, start=2):
                out[j, k] = pool[day].get(code, zero)[2]
    return out


def veto_mask(raw, risk, *, broad=False):
    """Only headline risk and dilution can veto. Contract amounts and sales ratios inform forecasts."""
    if (raw.shape != (len(risk), 5) or risk.ndim != 1 or not np.isfinite(raw).all()
            or not np.isfinite(risk).all() or (raw < 0).any() or (risk < 0).any() or (risk > 1).any()):
        raise ValueError('invalid adverse event panel')
    return (risk >= (.25 if broad else .5)) | (raw[:, 2:].max(axis=1) >= (5. if broad else 10.))


def trial_inputs(data, mixed, raw):
    """Split text_replay.mixed_features into isolated trial inputs and a filter score."""
    # Two six-column company event vectors, two industry changes, seven global changes.
    n, base = data['x'].shape
    offsets = np.asarray(data['offsets'])
    if (offsets.ndim != 1 or offsets.dtype.kind not in 'iu' or len(offsets) < 2
            or offsets[0] != 0 or offsets[-1] != n or (offsets[1:] <= offsets[:-1]).any()
            or len(data['sector']) != n or mixed.shape != (n, base + 21) or raw.shape != (n, 5)
            or not np.isfinite(raw).all() or (raw < 0).any()):
        raise ValueError('unexpected trial features')
    risk = np.maximum(mixed[:, base + 1], mixed[:, base + 7])
    shocks = mixed[:, -7:-4]
    sectors = np.empty((n, 3 * len(data['names'])))
    for a, b in pairwise(offsets):
        if not (shocks[a:b] == shocks[a]).all():
            raise ValueError('inconsistent international shock within a session')
        sectors[a:b] = sector_shocks(data['sector'][a:b], shocks[a], len(data['names']))
    # KRW billions, sales percentage and ownership loss. Fixed caps avoid fitting
    # the scale to future extreme contracts with a very small sales denominator.
    unit = np.array([1e9, 1., 1., 1., 1.])
    caps = np.array([1000., 100., 100., 100., 100.])
    numeric = np.log1p(np.minimum(raw / unit, caps)) / np.log1p(caps)
    return sectors, numeric, risk


def etf_paths(weights, opens, marks, *, buy, sell):
    """Rebalance parallel ETF/cash accounts at interval opens and mark every close."""
    if (weights.ndim != 2 or not weights.size or opens.shape != (len(weights),)
            or marks.ndim != 2 or len(marks) != len(weights) or not marks.size
            or not np.isfinite(weights).all() or (weights < 0).any() or (weights > 1).any()
            or not np.isfinite(opens).all() or not np.isfinite(marks).all()
            or (opens <= 0).any() or (marks <= 0).any() or not 0 < sell <= 1 <= buy < np.inf):
        raise ValueError('invalid ETF schedule')
    cash = np.ones(weights.shape[1])
    units = np.zeros_like(cash)
    path = [cash[None, :]]
    for weight, price, closes in zip(weights, opens, marks, strict=True):
        target = weight * (cash + units * price) / (price * buy)
        delta = target - units
        cash = cash - delta * price * np.where(delta > 0, buy, sell)
        if cash.min() < -1e-9:
            raise ArithmeticError('negative ETF cash')
        units = target
        path.append(cash + closes[:, None] * units)
    path[-1][-1] = cash + units * marks[-1, -1] * sell
    return np.vstack(path)
