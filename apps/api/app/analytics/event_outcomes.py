"""Offline hypothetical horizon returns on sealed event watches. No fills or order authority."""

import argparse
import json
import sqlite3
from collections import Counter
from datetime import UTC, date, datetime, timedelta
from fractions import Fraction
from pathlib import Path
from statistics import fmean

from app.analytics.event_intents import _HORIZONS, _tick
from app.analytics.numeric_costs import REFERENCE
from app.analytics.short_reaction import _stock_price, opening_reactions
from app.internal.stock_candidates import _sealed
from app.internal.stock_handoff import _verified
from app.krx_archive import access
from app.krx_archive.execution_evidence import MAX_BOOK_AGE, read_closed_tape
from app.krx_archive.preopen_auction import _private
from app.krx_archive.sessions import xkrx
from app.krx_archive.times import source_time

_INVALID = (OSError, ValueError, KeyError, TypeError, AttributeError, IndexError, ArithmeticError, sqlite3.Error)
_LONG = {'up_watch', 'relative_watch'}
_BENCHMARK = '069500'


def _valid_price(code, value):
    if code == _BENCHMARK:
        return type(value) is int and value > 0 and value % 5 == 0
    return _stock_price(value)


def _books(tape, symbols, start, end):
    """First depth per symbol, with a recent unhalted print. Never seek a better later price."""
    books, latest, seen_books = {}, {}, set()
    try:
        _private(tape)
        path = tape / f'krx-{start.astimezone(access.KST).date()}.sqlite3'
        with read_closed_tape(path) as db:
            if db is None:
                return {}
            # Tape v1 writes UTC datetime.isoformat() in research_tape._row,
            # including +00:00 on exact seconds. Compare in that same encoding.
            rows = db.execute("""
                SELECT symbol, source, observed_at, received_at, halted, bid, ask, bid_size, ask_size,
                       price, volume, cumulative_volume
                FROM observations
                WHERE received_at >= ? AND received_at < ? AND source IN ('H0STCNT0','H0STASP0')
                    AND symbol IN (SELECT value FROM json_each(?))
                ORDER BY received_at, rowid
            """, ((start - MAX_BOOK_AGE).astimezone(UTC).isoformat(), end.astimezone(UTC).isoformat(),
                  json.dumps(sorted(symbols))))
            for code, source, observed, received, halted, bid, ask, bids, asks, price, size, total in rows:
                if code in seen_books:
                    continue
                try:
                    at, seen = source_time(observed), source_time(received)
                except (TypeError, ValueError, OverflowError):
                    seen_books.add(code)
                    continue
                if source == 'H0STCNT0':
                    valid = (halted == 0 and at <= seen < at + MAX_BOOK_AGE and _valid_price(code, price)
                             and type(total) is int and type(size) is int and 0 < size <= total)
                    previous = latest.get(code)
                    # A halt or invalid print wins ties until a strictly newer print arrives.
                    if previous is None or at > previous[0] or (at == previous[0] and not valid):
                        latest[code] = at, valid
                    continue
                if at < start or seen < start:
                    continue
                seen_books.add(code)
                trade, active = latest.get(code, (None, False))
                if (active and trade <= at <= seen < trade + MAX_BOOK_AGE and seen < end
                        and halted in (None, 0) and _valid_price(code, bid) and _valid_price(code, ask) and bid < ask
                        and all(type(n) is int and n > 0 for n in (bids, asks))):
                    books[code] = bid, ask
    except _INVALID:
        return {}
    return books


def _outcomes(root, panel, watch, opening, available, as_of, result, returns, excess):
    symbols = {r['symbol'] for name in _HORIZONS for r in watch[name] if r['status'] in _LONG}
    if not symbols:
        return
    if any(r['status'] == 'relative_watch' for r in watch['signal']):
        symbols.add(_BENCHMARK)
    tape = root.parent / 'tape'
    end = min(available + MAX_BOOK_AGE, opening + timedelta(minutes=15))
    entries = _books(tape, symbols, available, end) if end <= as_of else {}
    reactions = opening_reactions(tape, available.date(), symbols, available) if entries else {}
    for name in _HORIZONS:
        lane = result[name]
        exits = None
        for row in watch[name]:
            if row['status'] not in _LONG:
                continue
            code = row['symbol']
            if end > as_of:
                lane['awaiting_entry_window'] += 1
                continue
            if code not in entries:
                lane['missing_evidence']['entry_book'] += 1
                continue
            try:
                reaction = reactions[code]
                _verified(root, panel, watch, code, name, available, reactions=reactions)
            except _INVALID:
                lane['missing_evidence']['review_or_opening_tape'] += 1
                continue
            bid, ask = entries[code]
            anchor = reaction['last_price']
            outside = ask > anchor
            if name == 'short':
                invalidation = Fraction(2 * anchor - abs(anchor - reaction['first_price']), 2)
                outside = outside or invalidation <= 0 or bid <= _tick(invalidation, up=True)
            if outside:
                lane['outside_entry_limits'] += 1
                continue
            exit_at = xkrx().session_close(row['last_session']).to_pydatetime() - timedelta(minutes=11)
            if as_of < exit_at + MAX_BOOK_AGE:
                lane['pending'] += 1
                continue
            if exits is None:
                exits = _books(tape, symbols, exit_at, exit_at + MAX_BOOK_AGE)
            if code not in exits:
                lane['missing_evidence']['exit_book'] += 1
                continue
            ratio = exits[code][0] / ask
            returns[name].append(ratio)
            if name == 'signal' and _BENCHMARK in entries and _BENCHMARK in exits:
                # The stock tax scenario does not apply to the ETF. Compare gross to gross.
                excess.append(100 * (ratio - exits[_BENCHMARK][0] / entries[_BENCHMARK][1]))


def evaluate(archive: Path, *, as_of: datetime) -> dict:
    """Report per-lane coverage without exporting the underlying filings or reviews."""
    root = archive / 'event-monitor'
    _private(archive)
    _private(root)
    if root.resolve() != root or as_of.utcoffset() is None:
        raise ValueError('expected a physical archive and aware cutoff')
    result = {
        'measure': 'hypothetical_horizon', 'advisory_only': True, 'executable': False,
        'as_of': as_of.isoformat(), 'sessions': [], 'invalid_watch_files': 0,
        'costs': REFERENCE.describe(),
    }
    returns: dict[str, list[float]] = {name: [] for name in _HORIZONS}
    excess: list[float] = []
    for name, horizon in _HORIZONS.items():
        result[name] = {
            'horizon_sessions': horizon, 'watches': Counter(), 'missing_evidence': Counter(),
            'outside_entry_limits': 0, 'awaiting_entry_window': 0, 'pending': 0,
            'mean_gross_pct': None, 'mean_net_pct': None,
        }
    for path in sorted(root.glob('*-watch.json')):
        try:
            day = date.fromisoformat(path.name.removesuffix('-watch.json'))
            if path.name != f'{day}-watch.json':
                raise ValueError('noncanonical session')
            opening = xkrx().session_open(str(day)).to_pydatetime()
            panel, watch, _, lanes = _sealed(root, day, opening)
            available = source_time(watch['completed_at'])
            if available > as_of:
                continue
            if available < opening or available.date() != day or any(
                not isinstance(status, str) for entries in lanes.values() for _, status in entries
            ):
                raise ValueError('inconsistent watch')
        except _INVALID:
            result['invalid_watch_files'] += 1
            continue
        result['sessions'].append(str(day))
        for name in _HORIZONS:
            result[name]['watches'].update(r['status'] for r in watch[name])
        _outcomes(root, panel, watch, opening, available, as_of, result, returns, excess)
    result['signal']['benchmark'] = {
        'symbol': _BENCHMARK, 'matched': len(excess), 'mean_gross_excess_pp': fmean(excess) if excess else None,
    }
    for name, ratios in returns.items():
        result[name]['matured'] = len(ratios)
        if ratios:
            result[name]['mean_gross_pct'] = 100 * (fmean(ratios) - 1)
            result[name]['mean_net_pct'] = 100 * (fmean(ratios) * REFERENCE.multiplier() - 1)
    return result


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--archive', type=Path, required=True)
    args = parser.parse_args(argv)
    print(json.dumps(evaluate(args.archive, as_of=access.now()), sort_keys=True, allow_nan=False))


if __name__ == '__main__':
    main()
