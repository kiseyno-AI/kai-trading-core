"""Read-only stop and entry experiments on archived WAIT decisions and KRX books."""

import argparse
import json
from collections import Counter, defaultdict
from dataclasses import replace
from datetime import datetime, timedelta
from pathlib import Path
from statistics import median

from app.analytics.numeric_costs import PaperCosts
from app.analytics.wait_payoff_replay import forecast, observed_exit, portfolio
from app.analytics.wait_price_paths import _execution, recheck_exit
from app.analytics.wait_pricing_replay import (
    _current,
    _first,
    _hurdle_cost,
    paired_entries,
    pricing_panel,
)
from app.analytics.wait_quote_tape import Book, books
from app.analytics.wait_reach import resolved
from app.orders.wait_pricing import MIN_RATIO, tick


def uid(r):
    return r['source_snapshot_id']


def classify(row, sessions, bars, quote):
    """Mutually exclusive outcomes. A later high says nothing about surviving to that high."""
    result = resolved(row, sessions, bars, quote)
    if not result or result[0] != 'stop_first':
        return None
    if result[1]:
        return 'reached'
    if result[2] == row['holding_horizon_sessions']:
        return 'last'
    end = row['horizon_end_at'][:10]
    return 'below' if bars[row['symbol'], end][3] < row['stop_loss_price'] else 'other'


def opening_age(row, records):
    stamp = datetime.fromisoformat(records[uid(row)]['entry']['price_as_of'])
    return (stamp - datetime.fromisoformat(row['entry_session_open_at'])).total_seconds()


def cohorts(rows, sessions, bars, quotes, atr, records):
    samples = defaultdict(list)
    for r in rows:
        k = uid(r)
        bucket = classify(r, sessions, bars, quotes.get(k))
        if not bucket:
            continue
        p = quotes[k].price
        samples[bucket].append(
            {
                'minutes': opening_age(r, records) / 60,
                'target_atr': (r['target_price'] - p) / atr[k],
                'stop_atr': (p - r['stop_loss_price']) / atr[k],
                'volatility_pct': 100 * atr[k] / p,
                'score': r['score'],
                'expiry_pct': 100 * (bars[r['symbol'], r['horizon_end_at'][:10]][3] / p - 1),
            }
        )
        if bucket == 'below':
            stopped = resolved(r, sessions, bars, quotes[k])[2]
            window = [d for d in sessions if r['entry_session'] <= d <= r['horizon_end_at'][:10]]
            later = [bars[r['symbol'], d] for d in window[stopped:]]
            if later and all(high < p and close < r['stop_loss_price'] for _, high, _, close in later):
                samples['persistent_subset'].append(samples[bucket][-1])
    return {
        tag: {
            'count': len(values),
            'median': {field: median(v[field] for v in values) for field in values[0]},
            'first_5m': sum(v['minutes'] < 5 for v in values),
        }
        for tag, values in samples.items()
    }


def choose_stop(row, bid, ask, distance, mode):
    """Keep the original entry gate. Only bounded and strict recheck economics on widened exits."""
    old = row['stop_loss_price']
    if mode == 'same':
        return old
    raw = ask - distance
    if raw <= 0:
        return None
    wide = min(old, int(raw // tick(raw)) * tick(raw))
    if mode == 'wide':
        return wide
    if mode == 'bounded':
        cost = _hurdle_cost(bid, ask)
        required = ask + cost - (row['target_price'] - ask - cost) / float(MIN_RATIO)
        step = tick(required)
        floor = int(required // step) * step
        wide = min(old, max(wide, floor + step if floor < required else floor))
    elif mode != 'strict':
        raise ValueError('unknown stop rule')
    return wide if _current(row | {'stop_loss_price': wide}, bid, ask) else None


def replay_books(rows, path, distances, mode, timing, *, delayed=False):
    """Confirm breakouts on a fresh book or wait for a pullback and a one-tick rebound."""
    first: dict[int, Book] = {}
    low: dict[int, Book] = {}
    stops = {}
    signals: dict[int, Book] = {}

    def allow(r, book):
        k = uid(r)
        if k in signals:
            signal = signals[k]
            if (
                book.as_of - signal.received < timedelta(seconds=1)
                or book.received - signal.received > timedelta(seconds=5)
                or book.ask > signal.ask
            ):
                return False
        elif timing == 'confirm':
            anchor = first.setdefault(k, book)
            trough = low.setdefault(k, book)
            if r['buy_direction'] == 'at_or_above':
                if (
                    book.as_of - anchor.received < timedelta(seconds=3)
                    or book.bid < anchor.bid
                    or book.ask > anchor.ask
                ):
                    return False
            else:
                if book.as_of <= anchor.received:
                    return False
                if book.ask < trough.ask:
                    low[k] = book
                    return False
                if (
                    book.as_of <= trough.received
                    or trough.ask >= anchor.ask
                    or not trough.ask + tick(trough.ask) <= book.ask <= anchor.ask
                ):
                    return False
        elif timing != 'now' and book.as_of < datetime.fromisoformat(r['entry_session_open_at']) + timedelta(
            minutes=int(timing)
        ):
            return False
        selected = choose_stop(r, book.bid, book.ask, distances[k], mode)
        if selected is None:
            return False
        if delayed and k not in signals:
            signals[k] = book
            return False
        stops[k] = selected
        return True

    entries = paired_entries(rows, None, path, allow_book=allow, exit_stops=stops)
    return entries, stops


def width(row):
    return 0.5 if row['buy_direction'] == 'at_or_above' else 0.75


def revised_quote(row, stop, quote, records, bars):
    if stop == row['stop_loss_price']:
        return quote
    revised = row | {'stop_loss_price': stop}
    return recheck_exit(revised, quote, records[uid(row)], bars[row['symbol'], row['entry_session']])


def recovery(rows, sessions, bars, quotes, records, atr):
    """Path diagnostic only. Never reference these hindsight cohorts in a trade rule."""
    outcomes: dict[str, Counter] = defaultdict(Counter)
    for r in rows:
        k = uid(r)
        tag = classify(r, sessions, bars, quotes.get(k))
        if tag not in ('reached', 'below'):
            continue
        q = quotes[k]
        stop = choose_stop(r, None, q.price, width(r) * atr[k], 'wide')
        if stop is None:
            continue
        revised = r | {'stop_loss_price': stop}
        updated = revised_quote(r, stop, q, records, bars)
        days = [d for d in sessions if r['entry_session'] <= d <= r['horizon_end_at'][:10]]
        for adverse in (False, True):
            for day in days:
                hit, _ = observed_exit(revised, bars[r['symbol'], day], q.price, day, updated, 1, adverse=adverse)
                if hit:
                    outcomes[tag + ('_adverse' if adverse else '')][hit[1]] += 1
                    break
    return outcomes


def first_entries(rows, base, atr, records, bars, mode, timing, ticks):
    entries, stops = {}, {}
    for r in rows:
        k = uid(r)
        if k not in base or (timing != 'now' and opening_age(r, records) < int(timing) * 60):
            continue
        q = base[k]
        bid = q.price
        for _ in range(ticks):
            bid -= tick(bid - 1)
        stop = choose_stop(r, bid, q.price, atr[k] * width(r), mode)
        if stop is not None:
            stops[k] = stop
            entries[k] = revised_quote(r, stop, q, records, bars)
    return entries, stops


def compare(rows, sessions, bars, quotes, records, atr, paths, calm):
    """Original eligibility, risk reservations, targets and holding windows stay fixed."""
    refs = {uid(r): r['stop_loss_price'] for r in rows}
    distances = {uid(r): atr[uid(r)] * width(r) for r in rows}
    first = {n: _first(rows, None, quotes, n) for n in (1, 2)}
    paired_days = [d for d in sessions if d >= min(paths)] if paths else []
    groups = {}
    for d, path in paths.items():
        group = [r for r in rows if r['entry_session'] == d]
        symbols = {r['symbol'] for r in group}
        groups[d] = (group, [b for b in path if b.symbol in symbols])

    def simulate(days, entries, stops, **options):
        plans = [r | {'stop_loss_price': stops[uid(r)]} if uid(r) in stops else r for r in rows]
        return portfolio(plans, days, bars, asks=entries, reference_stops=refs, **options)

    result = {}
    first_books = {}
    by_id = {uid(r): r for r in rows}
    variants = [
        ('same', 'now'),
        ('same', '5'),
        ('same', '15'),
        ('same', 'confirm'),
        ('wide', 'now'),
        ('strict', 'now'),
        ('bounded', 'now'),
        ('bounded', '5'),
        ('bounded', 'confirm'),
    ]
    for mode, timing in variants:
        info = {}
        if timing != 'confirm':
            one = first_entries(rows, first[1], atr, records, bars, mode, timing, 1)
            two = first_entries(rows, first[2], atr, records, bars, mode, timing, 2)
            mid = len(sessions) // 2
            funded: set[int] = set()
            info['one_tick'] = simulate(sessions, *one, funded_ids=funded)
            if mode == 'same' and timing == 'now':
                info['one_tick']['recovery_candidates_funded'] = sum(
                    classify(by_id[k], sessions, bars, quotes[k]) == 'reached' for k in funded
                )
            if mode in ('wide', 'bounded') and timing == 'now':
                info['size_only'] = simulate(sessions, {k: first[1][k] for k in one[0]}, one[1], original_exits=True)
            info['two_ticks'] = simulate(sessions, *two)
            info['adverse'] = simulate(sessions, *one, adverse=True)
            info['stress'] = simulate(sessions, *one, stress=True)
            info['late'] = simulate(sessions[mid:], *one)
            if timing == 'now' and mode in ('same', 'bounded'):
                info['calm'] = simulate(sessions, {k: q for k, q in one[0].items() if k in calm}, one[1])
        if paired_days:
            entries, stops = {}, {}
            for group, path in groups.values():
                filled, prices = replay_books(group, path, distances, mode, timing)
                entries.update(filled)
                stops.update(prices)
            info['paired'] = simulate(paired_days, entries, stops)
            if timing == 'confirm' or (mode == 'same' and timing == 'now'):
                late_quotes, late_stops = {}, {}
                for group, path in groups.values():
                    delayed_entries, prices = replay_books(group, path, distances, mode, timing, delayed=True)
                    late_quotes.update(delayed_entries)
                    late_stops.update(prices)
                info['paired_delayed'] = simulate(paired_days, late_quotes, late_stops)
            if mode == 'same' and timing == 'now':
                first_books = entries
            if mode in ('wide', 'bounded') and timing == 'now':
                info['paired_size_only'] = simulate(
                    paired_days, {k: first_books[k] for k in entries}, stops, original_exits=True
                )
            if timing == 'confirm':
                capped = {
                    k: replace(q, quantity=min(q.quantity, first_books[k].quantity)) for k, q in entries.items()
                }
                info['paired_depth_cap'] = simulate(paired_days, capped, stops)
            if entries:
                info['paired']['worst_without_one_symbol_pct'] = min(
                    simulate(paired_days, {k: q for k, q in entries.items() if by_id[k]['symbol'] != skip}, stops)[
                        'return_pct'
                    ]
                    for skip in {by_id[k]['symbol'] for k in entries}
                )
            if timing == 'now' and mode in ('same', 'bounded'):
                info['paired_calm'] = simulate(paired_days, {k: q for k, q in entries.items() if k in calm}, stops)
        result[mode + '_' + timing] = info
    return result


def calmer(rows, atr):
    """Relative volatility is known before opening. Include all decisions in each role's median."""
    by_date = defaultdict(list)
    for r in rows:
        by_date[r['entry_session']].append(atr[uid(r)] / r['trigger_price'])
    cut = {day: median(v) for day, v in by_date.items()}
    return {uid(r) for r in rows if atr[uid(r)] / r['trigger_price'] <= cut[r['entry_session']]}


def study(as_of, ledger, tape, lookback_days):
    groups, sessions, bars, atr, asks, records, _ = pricing_panel(as_of, ledger, lookback_days)
    if not sessions:
        raise ValueError('no closed sessions')
    past = [r for group in groups.values() for r in group if r['entry_session'] <= sessions[-1] and uid(r) in atr]
    _, quotes = _execution(past, bars, asks, atr, records, 'original')
    paths = {}
    for day in sessions:
        names = {r['symbol'] for r in past if r['entry_session'] == day}
        path = list(books(tape, day, names, as_of=as_of))
        if path:
            paths[day] = path
    out = {}
    for role, group in groups.items():
        rows = [r for r in past if r['decision_agent_name'] == role]
        selected = [r for r in rows if (forecast(r, group)['band_net_pct'] or 0) > 0]
        horizon = 3 if role == 'short-term-decider' else 5
        comparable = [r for r in rows if r['holding_horizon_sessions'] == horizon]
        calm = calmer(rows, atr)
        out[role] = {
            'horizon': horizon,
            'cohorts': cohorts(comparable, sessions, bars, quotes, atr, records),
            'recovery': recovery(comparable, sessions, bars, quotes, records, atr),
            'band': compare(selected, sessions, bars, quotes, records, atr, paths, calm),
            'all_wait': compare(rows, sessions, bars, quotes, records, atr, paths, calm),
        }
    return {
        'sessions': [sessions[0], sessions[-1]],
        'late_from': sessions[len(sessions) // 2],
        'paired_days': sorted(paths),
        'costs': PaperCosts().describe(),
        'roles': out,
    }


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--as-of', type=datetime.fromisoformat, required=True)
    parser.add_argument('--ledger', type=Path, required=True)
    parser.add_argument('--tape', type=Path, required=True)
    parser.add_argument('--lookback-days', type=int, required=True)
    args = parser.parse_args()
    print(json.dumps(study(args.as_of, args.ledger, args.tape, args.lookback_days), allow_nan=False))
