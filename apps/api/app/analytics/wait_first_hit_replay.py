"""Read-only first-hit forecasts and conditional paper purchases for original WAIT decisions."""

import argparse
import json
from collections import defaultdict
from dataclasses import replace
from datetime import datetime
from functools import lru_cache
from pathlib import Path

import numpy as np

from app.analytics.wait_first_hit import COSTS, OUTCOMES, label, lane, train
from app.analytics.wait_payoff_replay import forecast, portfolio
from app.analytics.wait_price_paths import _execution
from app.analytics.wait_pricing_replay import _first, paired_entries, pricing_panel
from app.analytics.wait_quote_tape import books
from app.orders.wait_pricing import pricing_plan


def comparison(rows, sessions, bars, atr, quotes, models, paths, plans):
    """Keep pre-open cash reservations and eligibility unchanged apart from the probability filter."""
    by_id = {r['source_snapshot_id']: r for r in rows}
    available = {k for k in by_id if models[k] is not None}

    @lru_cache(maxsize=4096)
    def profitable(uid, ask):
        return uid in available and models[uid].predict(by_id[uid], ask, atr[uid]).net_pct > 0

    def scenarios(baseline, positive, days, **opts):
        def run(entries):
            result = portfolio(rows, days, bars, asks=entries, pricing=plans, **opts)
            result['without_qualifying_ask'] = result.pop('without_ask')
            return result

        return {
            'baseline': run(baseline),
            'supported': run({k: q for k, q in baseline.items() if k in available}),
            'positive': run(positive),
            'fallback': run(positive | {k: q for k, q in baseline.items() if k not in available}),
        }

    result = {}
    for ticks in (1, 2):
        base = _first(rows, plans, quotes, ticks)
        passed = {uid: q for uid, q in base.items() if profitable(uid, q.price)}
        if ticks == 1:
            result['one_tick'] = scenarios(base, passed, sessions)
            result['stress'] = scenarios(base, passed, sessions, stress=True)
            result['adverse'] = scenarios(base, passed, sessions, adverse=True)
        else:
            result['two_ticks'] = scenarios(base, passed, sessions)
    if paths:
        grouped = defaultdict(list)
        for r in rows:
            grouped[r['entry_session']].append(r)
        actual, filtered = {}, {}

        def eligible(row, ask):
            return profitable(row['source_snapshot_id'], ask)

        for day, path in paths.items():
            actual.update(paired_entries(grouped[day], plans, path))
            filtered.update(paired_entries(grouped[day], plans, path, allow_entry=eligible))
        result['paired'] = scenarios(actual, filtered, [d for d in sessions if d >= min(paths)])
    return result


def rolling_models(rows, history, as_of):
    """Freeze the fit at each opening auction. A future session can only use today's evidence."""
    cache = {}
    models = {}
    for row in rows:
        cutoff = min(as_of, datetime.fromisoformat(row['entry_session_open_at']))
        key = lane(row), cutoff
        if key not in cache:
            cache[key] = train(history, *key)
        models[row['source_snapshot_id']] = cache[key]
    return models


def _rates(vectors):
    return dict(zip(OUTCOMES, map(float, np.mean(vectors, axis=0)), strict=True))


def calibration(rows, labels, quotes, atr, models):
    """Evaluate unrounded probabilities only on subsequently resolved, out-of-time asks."""
    actual, predicted, prior, days = [], [], [], []
    for row in rows:
        uid = row['source_snapshot_id']
        if uid not in labels or models[uid] is None:
            continue
        pred = models[uid].predict(row, quotes[uid].price, atr[uid])
        days.append(row['entry_session'])
        actual.append(np.eye(3)[labels[uid].outcome])
        predicted.append(pred.probabilities)
        prior.append(models[uid].base)
    result = {
        'mature': sum(r['source_snapshot_id'] in labels for r in rows),
        'tested': len(actual),
        'days': len(set(days)),
    }
    if not actual:
        return result
    observed = np.array(actual)
    return result | {
        'predicted': _rates(predicted),
        'observed': _rates(actual),
        'brier': float(((predicted - observed) ** 2).sum(axis=1).mean()),
        'base_brier': float(((prior - observed) ** 2).sum(axis=1).mean()),
    }


def _next(rows, atr, models):
    forecasts = []
    for r in rows:
        k = r['source_snapshot_id']
        if models[k] is None:
            continue
        pred = models[k].predict(r, r['trigger_price'], atr[k])
        forecasts.append(
            {
                'symbol': r['symbol'],
                'session': r['entry_session'],
                'horizon': r['holding_horizon_sessions'],
                'trigger': r['trigger_price'],
                'p': dict(zip(OUTCOMES, pred.probabilities, strict=True)),
                'conditional_net_pct': pred.net_pct,
            }
        )
    return {
        'plans': len(rows),
        'mean_at_trigger': _rates([list(f['p'].values()) for f in forecasts]) if forecasts else None,
        'positive_at_trigger': sum(f['conditional_net_pct'] > 0 for f in forecasts),
        'forecasts': forecasts,
    }


def study(as_of, ledger, tape, lookback_days):
    captures: dict[tuple[str, str], datetime] = {}
    groups, sessions, bars, atr, asks, records, supplemental = pricing_panel(
        as_of,
        ledger,
        lookback_days,
        capture_times=captures,
    )
    roles = {}
    for role, group in groups.items():
        eligible = [r for r in group if r['source_snapshot_id'] in atr]
        historical = [r for r in eligible if r['entry_session'] <= sessions[-1]]
        upcoming = [r for r in eligible if r['entry_session'] > sessions[-1]]
        shortlist = [r for r in historical if (forecast(r, group)['band_net_pct'] or 0) > 0]
        _, quotes = _execution(historical, bars, asks, atr, records, 'original')
        labels = {}
        for r in historical:
            uid = r['source_snapshot_id']
            example = label(r, sessions, bars, captures, quotes.get(uid), atr[uid])
            if example is not None:
                labels[uid] = example
        models = rolling_models(eligible, list(labels.values()), as_of)
        paths = {}
        for d in sessions:
            symbols = {r['symbol'] for r in historical if r['entry_session'] == d}
            frames = list(books(tape, d, symbols, as_of=as_of))
            if frames:
                paths[d] = frames
        coverage = {(f.symbol, d) for d, path in paths.items() for f in path}
        plans = {r['source_snapshot_id']: pricing_plan(r, atr[r['source_snapshot_id']]) for r in shortlist}
        first = _first(shortlist, None, quotes, 1)
        selected, skipped = [], []
        for r in shortlist:
            uid = r['source_snapshot_id']
            if uid in first and models[uid] is not None:
                pred = models[uid].predict(r, first[uid].price, atr[uid])
                if pred.net_pct > 0:
                    selected.append(r)
                else:
                    skipped.append(r)
        info = {
            'selected_validation': calibration(selected, labels, quotes, atr, models),
            'skipped_validation': calibration(skipped, labels, quotes, atr, models),
            'missing_atr': len(group) - len(eligible),
            'quoted': len(quotes),
            'paired_sessions': sorted(paths),
            'paired_shortlist': sum((r['symbol'], r['entry_session']) in coverage for r in shortlist),
            'validation': {
                h: calibration([r for r in historical if lane(r)[1] == h], labels, quotes, atr, models)
                for h in sorted({lane(r)[1] for r in historical})
            },
            'next': _next(upcoming, atr, models),
            'band': comparison(shortlist, sessions, bars, atr, quotes, models, paths, None),
            'core': comparison(shortlist, sessions, bars, atr, quotes, models, paths, plans),
            'all_wait': comparison(historical, sessions, bars, atr, quotes, models, paths, None),
        }
        if role == 'signal-decider':
            sized = {k: replace(p, risk_stop=p.stop) for k, p in plans.items()}
            info['atr_size_only'] = comparison(shortlist, sessions, bars, atr, quotes, models, paths, sized)
        roles[role] = info
    return {
        'from': sessions[0],
        'through': sessions[-1],
        'supplemental': supplemental,
        'costs': COSTS.describe(),
        'roles': roles,
    }


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--as-of', type=datetime.fromisoformat, required=True)
    parser.add_argument('--ledger', type=Path, required=True)
    parser.add_argument('--tape', type=Path, required=True)
    parser.add_argument('--lookback-days', type=int, required=True)
    opt = parser.parse_args()
    print(json.dumps(study(opt.as_of, opt.ledger, opt.tape, opt.lookback_days), allow_nan=False))
