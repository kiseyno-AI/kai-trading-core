"""Isolated Core WAIT pricing comparisons on fixed shortlists and timestamped books."""

import argparse
import json
from collections import defaultdict
from dataclasses import replace
from datetime import date, datetime
from pathlib import Path

from app.analytics.numeric_costs import PaperCosts
from app.analytics.wait_payoff_replay import QuoteEntry, forecast, load_panel, portfolio
from app.analytics.wait_price_paths import _execution, _inputs, align, in_band
from app.analytics.wait_quote_tape import books
from app.analytics.wait_supplemental_asks import supplemental_asks
from app.orders.wait_pricing import MIN_RATIO, pricing_plan, tick


def _hurdle_cost(bid, ask):
    return ask * (0.005 + 2 * (ask - bid) / (ask + bid))


def _current(row, bid, ask):
    cost = _hurdle_cost(bid, ask)
    return (row['target_price'] - ask - cost) >= float(MIN_RATIO) * (ask - row['stop_loss_price'] + cost)


def paired_entries(
    rows, plans, path, *, first_only=False, allow_entry=None, allow_book=None, exit_targets=None, exit_stops=None
):
    """One lane and session. No fill accumulation across repeated level-one updates."""
    pending = {r['symbol']: r for r in rows}
    if len(pending) != len(rows):
        raise ValueError('expected one decision per symbol')
    latest: dict[int, datetime] = {}
    arrived: dict[int, datetime] = {}
    entries: dict[int, QuoteEntry] = {}
    exits: dict[int, list[tuple[int, float, str]]] = defaultdict(list)
    for book in path:
        row = pending.get(book.symbol)
        if not row or book.bid % tick(book.bid) or book.ask % tick(book.ask):
            continue
        uid = row['source_snapshot_id']
        if uid in latest and book.as_of < latest[uid]:
            continue
        latest[uid] = book.as_of
        if uid in entries:
            target = row['target_price'] if exit_targets is None else exit_targets[uid]
            stop = row['stop_loss_price'] if exit_stops is None else exit_stops[uid]
            if book.as_of <= arrived[uid] or stop < book.bid < target:
                continue
            # Only larger sizes can affect the first executable exit for a funded position.
            if exits[uid] and book.bid_size <= exits[uid][-1][0]:
                continue
            reason = 'stop_first' if book.bid <= stop else 'target_first'
            exits[uid].append((book.bid_size, book.bid, reason))
            if book.bid_size >= entries[uid].quantity:
                del pending[book.symbol]
            continue
        if book.bid <= row['stop_loss_price']:
            del pending[book.symbol]
            continue
        if not in_band(row, book.ask):
            continue
        if plans is None:
            eligible = _current(row, book.bid, book.ask)
        else:
            eligible = plans[uid].quote(bid=book.bid, ask=book.ask, depth=book.ask_size).eligible
        if (
            eligible
            and (allow_entry is None or allow_entry(row, book.ask))
            and (allow_book is None or allow_book(row, book))
        ):
            arrived[uid] = book.received
            entries[uid] = QuoteEntry(book.ask, book.ask_size, ask_size=book.ask_size)
        elif first_only:
            del pending[book.symbol]
    return {uid: replace(quote, exit_bids=tuple(exits[uid])) for uid, quote in entries.items()}


def _first(rows, plans, quotes, ticks):
    result = {}
    for row in rows:
        uid = row['source_snapshot_id']
        quote = quotes.get(uid)
        if not quote:
            continue
        bid = quote.price
        for _ in range(ticks):
            bid -= tick(bid - 1)
        if bid <= row['stop_loss_price']:
            continue
        if plans is None:
            eligible = _current(row, bid, quote.price)
        else:
            eligible = plans[uid].quote(bid=bid, ask=quote.price, depth=quote.quantity).eligible
        if eligible:
            result[uid] = quote
    return result


def compare(rows, sessions, bars, atr, asks, records, paths, *, recent):
    """Replay one lane. All rules reserve cash for the same preselected names before seeing books."""
    if not rows:
        return {}
    if len({r['decision_agent_name'] for r in rows}) != 1:
        raise ValueError('mixed decision roles')
    grouped = defaultdict(list)
    for r in rows:
        grouped[r['entry_session']].append(r)
    _, original = _execution(rows, bars, asks, atr, records, 'original')
    variants = {'current': None, 'core': 0}
    if rows[0]['decision_agent_name'] == 'short-term-decider':
        variants.update(one_extra=1, two_extra=2, original_chase=None)
    else:
        variants['atr_size_only'] = 0
    results = {}
    for name, chase in variants.items():
        plans = (
            None
            if name == 'current'
            else {
                r['source_snapshot_id']: pricing_plan(r, atr[r['source_snapshot_id']], chase_ticks=chase)
                for r in rows
            }
        )
        if name == 'atr_size_only' and plans is not None:
            # Keep the same ATR sizing floor. Test whether charging volatility in the entry gate also helps.
            plans = {uid: replace(plan, risk_stop=plan.stop) for uid, plan in plans.items()}
        one = _first(rows, plans, original, 1)
        args = {'pricing': plans}
        runs = {
            'one_tick': portfolio(rows, sessions, bars, asks=one, **args),
            'two_ticks': portfolio(rows, sessions, bars, asks=_first(rows, plans, original, 2), **args),
            'stress': portfolio(rows, sessions, bars, asks=one, stress=True, **args),
            'adverse': portfolio(rows, sessions, bars, asks=one, adverse=True, **args),
            'recent': portfolio(rows, [d for d in sessions if d >= recent], bars, asks=one, **args),
        }
        if paths:
            for first in (True, False):
                observed = {}
                for day, path in paths.items():
                    observed.update(paired_entries(grouped[day], plans, path, first_only=first))
                days = [d for d in sessions if d >= min(paths)]
                runs['paired_first' if first else 'paired'] = portfolio(rows, days, bars, asks=observed, **args)
        for run in runs.values():
            run['without_qualifying_ask'] = run.pop('without_ask')
        results[name] = runs
    return results


def pricing_panel(as_of, ledger, lookback_days, *, capture_times=None):
    groups, sessions, bars, strict, _, snapshots = load_panel(
        as_of,
        ledger,
        lookback_days,
        capture_times=capture_times,
    )
    meta, atr = _inputs(snapshots)
    rows = [r for group in groups.values() for r in group if r['entry_session'] <= sessions[-1]]
    _, linked, quotes = align(rows, meta, ledger, bars, strict)
    records = {
        r['source_snapshot_id']: json.loads(
            (ledger / r['entry_session'] / f'{linked[r["source_snapshot_id"]]}.json').read_bytes()
        )
        for r in rows
        if r['source_snapshot_id'] in linked
    }
    asks, history = supplemental_asks(rows, bars, ledger, linked, quotes, records)
    return groups, sessions, bars, atr, asks, history, len(asks) - len(quotes)


def study(as_of, ledger, tape, lookback_days, recent):
    groups, sessions, bars, atr, asks, history, supplemental = pricing_panel(as_of, ledger, lookback_days)
    if recent > sessions[-1]:
        raise ValueError('no closed sessions in recent window')
    results = {}
    for role, group in groups.items():
        eligible = [r for r in group if r['source_snapshot_id'] in atr]
        historical = [r for r in eligible if r['entry_session'] <= sessions[-1]]
        upcoming = [r for r in eligible if r['entry_session'] > sessions[-1]]
        shortlist = [r for r in historical if (forecast(r, group)['band_net_pct'] or 0) > 0]
        paths = {}
        for day in sessions:
            symbols = {r['symbol'] for r in historical if r['entry_session'] == day}
            frames = list(books(tape, day, symbols, as_of=as_of))
            if frames:
                paths[day] = frames
        seen = {(f.symbol, day) for day, frames in paths.items() for f in frames}
        results[role] = {
            'absent_atr': len(group) - len(eligible),
            'historical': len(historical),
            'shortlist': len(shortlist),
            'paired_sessions': sorted(paths),
            'paired_shortlist': sum((r['symbol'], r['entry_session']) in seen for r in shortlist),
            'paired_candidates': sum(r['entry_session'] in paths for r in shortlist),
            'upcoming': len(upcoming),
            'score_eligible': sum(r['score'] >= 6 for r in upcoming),
            'possible_before_spread': sum(pricing_plan(r, atr[r['source_snapshot_id']]).cap > 0 for r in upcoming),
            'positive_band': compare(shortlist, sessions, bars, atr, asks, history, paths, recent=recent),
            'all_wait': compare(historical, sessions, bars, atr, asks, history, paths, recent=recent),
        }
    return {
        'from': sessions[0],
        'through': sessions[-1],
        'recent': recent,
        'supplemental': supplemental,
        'costs': PaperCosts().describe(),
        'roles': results,
    }


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--as-of', type=datetime.fromisoformat, required=True)
    parser.add_argument('--ledger', type=Path, required=True)
    parser.add_argument('--tape', type=Path, required=True)
    parser.add_argument('--lookback-days', type=int, required=True)
    parser.add_argument('--recent-from', type=date.fromisoformat, required=True)
    opt = parser.parse_args()
    print(
        json.dumps(
            study(opt.as_of, opt.ledger, opt.tape, opt.lookback_days, opt.recent_from.isoformat()), allow_nan=False
        )
    )
