"""Read-only WAIT volatility diagnostics and matched paper-account comparisons."""

from collections import Counter, defaultdict
from statistics import mean, median

from app.analytics.wait_payoff_replay import portfolio
from app.analytics.wait_pricing_replay import _first
from app.analytics.wait_reach import resolved
from app.analytics.wait_stop_replay import (
    calmer,
    first_entries,
    replay_books,
    uid,
    width,
)


def _paired(groups):
    """Average within each date first so busy days cannot dominate a contrast."""
    daily: dict[str, list[float]] = defaultdict(list)
    for key, (lo, hi) in groups.items():
        if lo and hi:
            daily[key[0]].append(mean(lo) - mean(hi))
    differences = [mean(v) for v in daily.values()]
    return {
        'days': len(differences),
        'higher': sum(x > 0 for x in differences),
        'lower': sum(x < 0 for x in differences),
        'mean_difference_pp': 100 * mean(differences) if differences else None,
    }


def recovery_rates(rows, sessions, bars, atr, q, *, low=None):
    """One role and horizon. All earlier stops count, including partial recoveries."""
    if low is None:
        low = calmer(rows, atr)
    counts: list[Counter[str]] = [Counter(), Counter()]
    levels: dict[str, list[float]] = defaultdict(list)
    strata: dict[tuple, tuple[list[int], list[int]]] = defaultdict(lambda: ([], []))
    tighter: dict[tuple, tuple[list[int], list[int]]] = defaultdict(lambda: ([], []))
    for r in rows:
        k = uid(r)
        outcome = resolved(r, sessions, bars, q.get(k))
        if not outcome:
            continue
        bucket = int(k not in low)
        sample = counts[bucket]
        sample['mature'] += 1
        event, reached, day = outcome
        if event != 'stop_first':
            continue
        if day == r['holding_horizon_sessions']:
            sample['last'] += 1
            continue
        sample['eligible'] += 1
        sample['reached'] += int(reached)
        dates = [d for d in sessions if r['entry_session'] <= d <= r['horizon_end_at'][:10]]
        later = [bars[r['symbol'], d] for d in dates[day:]]
        persistent = all(high < q[k].price and close < r['stop_loss_price'] for _, high, _, close in later)
        sample['persistent'] += int(persistent)
        relative = 100 * atr[k] / r['trigger_price']
        if reached or persistent:
            levels['reached' if reached else 'persistent'].append(relative)
        # Stop timing, entry price and outcomes are diagnostics only, never selection inputs.
        cell = (r['entry_session'], day, (q[k].price - r['stop_loss_price']) / atr[k] < 0.5)
        strata[cell][bucket].append(int(reached))
        tighter[(*cell, (r['target_price'] - q[k].price) / atr[k] <= 1)][bucket].append(int(reached))

    def summarize(c):
        return {
            **{field: c[field] for field in ('mature', 'eligible', 'reached', 'persistent', 'last')},
            'recovery_pct': 100 * c['reached'] / c['eligible'] if c['eligible'] else None,
            'early_stop_pct': 100 * c['eligible'] / c['mature'] if c['mature'] else None,
        }

    return {
        'lower': summarize(counts[0]),
        'upper': summarize(counts[1]),
        'median_atr_trigger_pct': {key: median(v) for key, v in levels.items()},
        'matched': _paired(strata),
        'matched_plus_target': _paired(tighter),
    }


def _accounts(rows, days, bars, entries, stops, low, *, omit_one=False, **options):
    """Hold idle the capital that would have gone to an excluded plan."""
    refs = {uid(r): r['stop_loss_price'] for r in rows}
    plans = [r | {'stop_loss_price': stops[uid(r)]} if uid(r) in stops else r for r in rows]

    def simulate(ids):
        return portfolio(plans, days, bars, asks=entries, reference_stops=refs, fill_ids=ids, **options)

    accounts = {}
    for tag, ids in [('all', refs.keys()), ('lower', refs.keys() & low), ('upper', refs.keys() - low)]:
        account = simulate(ids)
        if omit_one:
            symbols = {r['symbol'] for r in rows if uid(r) in ids and uid(r) in entries}
            returns = [
                simulate({uid(r) for r in rows if uid(r) in ids and r['symbol'] != omit})['return_pct']
                for omit in symbols
            ]
            account['without_one_symbol_pct'] = [min(returns), max(returns)] if returns else None
        accounts[tag] = account
    return accounts


def analyze(hist, shortlist, sessions, bars, atr, q, records, paths):
    """Consume the same timely, immutable replay inputs as wait_stop_replay.study.

    The median is fixed from the full same-role WAIT panel before any touches.
    Only paired tape supports intraday confirmation. Single asks can test the
    stop change in isolation. No account selection is based on a stop label.
    """
    results = {}
    for role, horizon in [('short-term-decider', 3), ('signal-decider', 5)]:
        role_rows = [r for r in hist if r['decision_agent_name'] == role]
        low = calmer(role_rows, atr)
        comparable = [r for r in role_rows if r['holding_horizon_sessions'] == horizon]
        results[role] = recovery_rates(comparable, sessions, bars, atr, q, low=low)

    rows = [r for r in hist if r['decision_agent_name'] == 'signal-decider']
    low = calmer(rows, atr)
    populations = {'all_wait': rows, 'band': [r for r in shortlist if r['decision_agent_name'] == 'signal-decider']}
    for tag in populations:
        results[tag] = {}
    distances = {uid(r): width(r) * atr[uid(r)] for r in rows}
    paired_days = [d for d in sessions if d >= min(paths)] if paths else []
    groups = [([r for r in rows if r['entry_session'] == d], path) for d, path in paths.items()]
    for mode, timing in [('same', 'now'), ('bounded', 'now'), ('bounded', 'confirm')]:
        variants: dict[str, tuple] = {}
        if timing == 'now':
            for n in (1, 2):
                base = _first(rows, None, q, n)
                first = first_entries(rows, base, atr, records, bars, mode, timing, n)
                variants['one_tick' if n == 1 else 'two_ticks'] = (sessions, *first, {})
                if n == 1:
                    variants['late'] = (sessions[len(sessions) // 2 :], *first, {})
                    variants['adverse'] = (sessions, *first, {'adverse': True})
        if paired_days:
            for delayed in (False, True):
                entries, stops = {}, {}
                for group, path in groups:
                    books, prices = replay_books(group, path, distances, mode, timing, delayed=delayed)
                    entries.update(books)
                    stops.update(prices)
                variants['delayed' if delayed else 'paired'] = (paired_days, entries, stops, {})
                if not delayed:
                    variants['stress'] = (paired_days, entries, stops, {'stress': True})
        for tag, population in populations.items():
            results[tag][mode + '_' + timing] = {
                name: _accounts(population, days, bars, entries, stops, low, omit_one=name == 'paired', **options)
                for name, (days, entries, stops, options) in variants.items()
            }
    return results
