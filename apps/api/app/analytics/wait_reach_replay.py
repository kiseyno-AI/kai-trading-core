"""Read-only WAIT entry flow, historical target reach and probability sizing trials."""

import argparse
import json
from collections import Counter, defaultdict
from datetime import datetime
from pathlib import Path
from statistics import mean, median

from app.analytics.wait_first_hit import COSTS, label, lane
from app.analytics.wait_first_hit_replay import rolling_models
from app.analytics.wait_payoff_replay import forecast, portfolio
from app.analytics.wait_price_paths import _execution
from app.analytics.wait_pricing_replay import (
    _current,
    _first,
    paired_entries,
    pricing_panel,
)
from app.analytics.wait_quote_tape import books
from app.analytics.wait_reach import capped, far, load_moves, resolved
from app.orders.wait_pricing import MIN_RATIO, tick


def uid(row):
    return row['source_snapshot_id']


def trigger_check(row):
    ask = row['trigger_price']
    return {
        'gross': row['target_price'] - ask >= float(MIN_RATIO) * (ask - row['stop_loss_price']),
        'net_one_tick': _current(row, ask - tick(ask - 1), ask),
    }


def diagnostics(rows, sessions, bars, quotes, atr, moves):
    counts: dict[str, Counter] = defaultdict(Counter)
    distances, stops, required = [], [], []
    strata: dict[tuple[str, bool], tuple[list[int], list[int]]] = defaultdict(lambda: ([], []))
    for r in rows:
        k = uid(r)
        hit = resolved(r, sessions, bars, quotes.get(k))
        if hit is None:
            continue
        ask = quotes[k].price
        up = (r['target_price'] - ask) / atr[k]
        down = (ask - r['stop_loss_price']) / atr[k]
        required.append(100 * (r['target_price'] / ask - 1))
        strata[r['entry_session'], down < 0.5][int(up <= 1)].append(int(hit[0] == 'target_first'))
        distances.append(up)
        stops.append(down)
        tags = ['all', 'within_atr' if up <= 1 else 'beyond_atr', 'tight' if down < 0.5 else 'wider']
        rare = far(r, ask, atr[k], moves[k])
        if rare is not None:
            tags.append('rare' if rare else 'common')
        for tag in tags:
            counts[tag]['n'] += 1
            counts[tag][hit[0]] += 1
            counts[tag]['later_target_after_stop'] += int(hit[1])
            counts[tag]['stop_by_day_two'] += int(hit[0] == 'stop_first' and hit[2] <= 2)
    # Compare near and distant targets within the same session and stop band. Weight dates equally.
    paired: dict[str, list[float]] = defaultdict(list)
    for (day, _), (distant, near) in strata.items():
        if near and distant:
            paired[day].append(mean(near) - mean(distant))
    delta = [mean(v) for v in paired.values()]
    return {
        'matched': {
            'days': len(delta),
            'near_wins': sum(x > 0 for x in delta),
            'near_loss': sum(x < 0 for x in delta),
            'mean_difference_pp': 100 * mean(delta) if delta else None,
        },
        'counts': counts,
        'target_atr': median(distances) if distances else None,
        'stop_atr': median(stops) if stops else None,
        'required_pct': median(required) if required else None,
    }


def compare(rows, sessions, bars, atr, asks, records, paths, moves, models):
    """All variants use the same pre-open pool, cash and risk limits per role."""
    output: dict[str, dict] = {}
    dates = [d for d in sessions if d >= min(paths)] if paths else []
    grouped = defaultdict(list)
    for r in rows:
        grouped[r['entry_session']].append(r)
    frames = {}
    for day, path in paths.items():
        names = {r['symbol'] for r in grouped[day]}
        frames[day] = [b for b in path if b.symbol in names]

    def paired(population, **kwargs):
        result = {}
        for day, path in frames.items():
            result.update(paired_entries([r for r in population if r['entry_session'] == day], None, path, **kwargs))
        return result

    def run(name, plans, first, pairs, weight=None, *, check=False):
        def account(dates, entries, **options):
            weights = None
            if weight is not None:
                weights = {uid(r): weight(r, entries[uid(r)].price) for r in plans if uid(r) in entries}
            return portfolio(plans, dates, bars, asks=entries, size_weights=weights, **options)

        data = {}
        if first is not None:
            for key, options in [('one_tick', {}), ('stress', {'stress': True}), ('adverse', {'adverse': True})]:
                data[key] = account(sessions, first, **options)
        if dates:
            data['paired'] = account(dates, pairs)
        if check:
            # Keep the same opportunity set and recompute capital after excluding each issuer in turn.
            data['two_ticks'] = account(sessions, {k: v for k, v in first.items() if k in wider})
            half = len(sessions) // 2
            data['early'] = account(sessions[:half], first)
            data['late'] = account(sessions[half:], first)
            for name_key, ds, qs in [('one_tick', sessions, first), ('paired', dates, pairs)]:
                if not ds or not qs:
                    continue
                omitted = [
                    account(ds, {k: v for k, v in qs.items() if symbols[k] != s})['return_pct']
                    for s in sorted({symbols[k] for k in qs})
                ]
                data[name_key]['worst_without_one_symbol_pct'] = min(omitted)
        output[name] = data

    _, original = _execution(rows, bars, asks, atr, records, 'original')
    base = _first(rows, None, original, 1)
    wider = _first(rows, None, original, 2)
    symbols = {uid(r): r['symbol'] for r in rows}
    seen: dict[int, bool | None] = {}

    def observe(r, b):
        seen.setdefault(uid(r), b.pressure)
        return True

    pair = paired(rows, allow_book=observe)
    run('original', rows, base, pair, check=True)
    run('pressure_required', rows, None, paired(rows, allow_book=lambda r, b: b.pressure is True))
    confirmed_or_unknown = paired(rows, allow_book=lambda r, b: b.pressure is not False)
    run('pressure_if_known', rows, None, confirmed_or_unknown)

    def gate(name, test):
        accepted = {uid(r): base[uid(r)] for r in rows if uid(r) in base and test(r, base[uid(r)].price)}
        run(name, rows, accepted, paired(rows, allow_entry=test))

    gate('stop_room', lambda r, p: p - r['stop_loss_price'] >= 0.5 * atr[uid(r)])

    def range_filter(entries, *, trigger, width=1.0):
        # Filter the first qualifying ask only. Never wait for a worse price to satisfy a distance test.
        return {
            uid(r): entries[uid(r)]
            for r in rows
            if uid(r) in entries
            and r['target_price'] - (r['trigger_price'] if trigger else entries[uid(r)].price) <= width * atr[uid(r)]
        }

    for tag, at_trigger in [('within_atr', False), ('plan_atr', True)]:
        run(tag, rows, range_filter(base, trigger=at_trigger), range_filter(pair, trigger=at_trigger), check=True)

    for width in (0.8, 1.2):
        run(
            f'width_{width}',
            rows,
            range_filter(base, trigger=False, width=width),
            range_filter(pair, trigger=False, width=width),
        )

    for quantile in (0.5, 0.75):
        revised = [capped(r, atr[uid(r)], moves[uid(r)], quantile) for r in rows]
        targets = {uid(r): r['target_price'] for r in revised}
        _, rechecked = _execution(revised, bars, asks, atr, records, 'original')
        tag = f'q{int(quantile * 100)}'
        run(tag + '_exit_only', revised, {k: rechecked[k] for k in base}, paired(rows, exit_targets=targets))
        run(tag + '_repriced', revised, _first(revised, None, rechecked, 1), paired(revised))

    allowed = {uid(r) for r in rows if far(r, r['trigger_price'], atr[uid(r)], moves[uid(r)]) is not True}
    run(
        'exclude_far',
        rows,
        {k: v for k, v in base.items() if k in allowed},
        {k: v for k, v in pair.items() if k in allowed},
    )

    def sizing(r, price):
        m = models[uid(r)]
        if m is None:
            return 1
        return 1 if m.predict(r, price, atr[uid(r)]).net_pct > 0 else 0.5

    run('half_control', rows, base, pair, lambda r, p: 0.5 if models[uid(r)] is not None else 1)
    run('probability_size', rows, base, pair, sizing)
    run('range_size', rows, base, pair, lambda r, p: 1 if r['target_price'] - p <= atr[uid(r)] else 0.5)
    run('flow_and_size', rows, None, confirmed_or_unknown, sizing)
    run(
        'combined',
        rows,
        range_filter(base, trigger=False),
        range_filter(confirmed_or_unknown, trigger=False),
        sizing,
    )
    return {'pressure': Counter(str(v) for v in seen.values()), 'results': output}


def study(as_of, ledger, tape, lookback_days):
    captures: dict[tuple[str, str], datetime] = {}
    groups, sessions, bars, atr, asks, records, _ = pricing_panel(
        as_of, ledger, lookback_days, capture_times=captures
    )
    eligible = [r for group in groups.values() for r in group if uid(r) in atr]
    if not sessions or not eligible:
        raise ValueError('no eligible decisions or closed sessions')
    past = [r for r in eligible if r['entry_session'] <= sessions[-1]]
    _, quotes = _execution(past, bars, asks, atr, records, 'original')
    history = [
        hit for r in past if (hit := label(r, sessions, bars, captures, quotes.get(uid(r)), atr[uid(r)])) is not None
    ]
    models = rolling_models(eligible, history, as_of)
    moves = load_moves(eligible, atr)
    paths = {}
    for day in sessions:
        names = {r['symbol'] for r in past if r['entry_session'] == day}
        path = list(books(tape, day, names, as_of=as_of, with_pressure=True))
        if path:
            paths[day] = path
    results = {}
    for role, group in groups.items():
        rows = [r for r in past if lane(r)[0] == role]
        selected = [r for r in rows if (forecast(r, group)['band_net_pct'] or 0) > 0]
        upcoming = [r for r in group if r['entry_session'] > sessions[-1] and uid(r) in atr]
        results[role] = {
            'missing_atr': sum(uid(r) not in atr for r in group),
            'upcoming': [
                {
                    'symbol': r['symbol'],
                    'session': r['entry_session'],
                    'horizon': lane(r)[1],
                    'windows': len(moves[uid(r)]),
                    'rare': far(r, r['trigger_price'], atr[uid(r)], moves[uid(r)]),
                    'target_atr': (r['target_price'] - r['trigger_price']) / atr[uid(r)],
                    'stop_atr': (r['trigger_price'] - r['stop_loss_price']) / atr[uid(r)],
                    'score': r['score'],
                    'at_trigger': trigger_check(r),
                }
                for r in upcoming
            ],
            'horizons': {
                h: diagnostics([r for r in rows if lane(r)[1] == h], sessions, bars, quotes, atr, moves)
                for h in sorted({lane(r)[1] for r in rows})
            },
            'band': compare(selected, sessions, bars, atr, asks, records, paths, moves, models),
            'all_wait': compare(rows, sessions, bars, atr, asks, records, paths, moves, models),
        }
    return {
        'start': sessions[0],
        'end': sessions[-1],
        'late_from': sessions[len(sessions) // 2],
        'paired_days': sorted(paths),
        'costs': COSTS.describe(),
        'roles': results,
    }


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--as-of', type=datetime.fromisoformat, required=True)
    parser.add_argument('--ledger', type=Path, required=True)
    parser.add_argument('--tape', type=Path, required=True)
    parser.add_argument('--lookback-days', type=int, required=True)
    args = parser.parse_args()
    print(json.dumps(study(args.as_of, args.ledger, args.tape, args.lookback_days), allow_nan=False))
