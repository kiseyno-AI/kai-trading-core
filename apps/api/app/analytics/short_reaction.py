"""Point-in-time, first-five-minute KRX evidence for offline event research."""

import json
import sqlite3
from bisect import bisect_right
from contextlib import closing, contextmanager
from datetime import date, datetime, timedelta
from itertools import groupby
from operator import itemgetter
from pathlib import Path

from app.krx_archive.execution_evidence import MAX_BOOK_AGE, read_closed_tape
from app.krx_archive.sessions import xkrx


@contextmanager
def _snapshot(path: Path):
    # Immutable mode hides committed WAL rows, so reserve it for sealed tapes.
    wal, shm = (Path(str(path) + suffix) for suffix in ('-wal', '-shm'))
    if any(p.is_symlink() for p in (path.parent, path, wal, shm)):
        raise ValueError('unexpected tape link')
    if not wal.exists():
        with read_closed_tape(path) as db:
            yield db
        return
    if not all(p.is_file() for p in (path, wal, shm)):
        raise ValueError('incomplete WAL')
    with closing(sqlite3.connect(path.absolute().as_uri() + '?mode=ro', uri=True, timeout=1)) as db:
        db.execute('PRAGMA trusted_schema=OFF')
        db.execute('PRAGMA query_only=ON')
        db.execute('BEGIN')
        if db.execute('PRAGMA user_version').fetchone() != (1,):
            raise ValueError('unsupported tape version')
        yield db


def _stock_price(price: int) -> bool:
    if type(price) is not int or price <= 0:
        return False
    tier = bisect_right((2_000, 5_000, 20_000, 50_000, 200_000, 500_000), price)
    return price % (1, 5, 10, 50, 100, 500, 1000)[tier] == 0


def _missing(reason: str) -> dict:
    return {'status': 'incomplete', 'reason': reason, 'return_bps': None, 'spread_bps': None}


def _reaction(rows, start, end):
    first = last = book = None
    count = volume = 0
    previous = None
    for _, source, observed, received, price, size, cumulative, halted, bid, ask, bids, asks in rows:
        try:
            at, seen = datetime.fromisoformat(observed), datetime.fromisoformat(received)
        except (TypeError, ValueError):
            return _missing('invalid_clock')
        if at.utcoffset() is None or seen.utcoffset() is None:
            return _missing('invalid_clock')
        if not start <= at < end or not start <= seen < end:
            continue
        if source == 'H0STCNT0' and halted != 0:
            return _missing('halted_or_invalid')
        if not at <= seen <= at + MAX_BOOK_AGE:
            if source == 'H0STCNT0':
                return _missing('invalid_clock')
            continue
        if source == 'H0STCNT0':
            if (not _stock_price(price) or type(size) is not int
                    or type(cumulative) is not int or not 0 < size <= cumulative):
                return _missing('halted_or_invalid')
            if previous is not None and cumulative - size != previous:
                return _missing('volume_gap')
            first = first or (at, price)
            last = (at, price)
            count += 1
            volume += size
            previous = cumulative
        if end - at <= MAX_BOOK_AGE and (source == 'H0STASP0' or (bids and asks)):
            book = None
            if (halted in (None, 0) and _stock_price(bid) and _stock_price(ask) and bid < ask
                    and type(bids) is int and type(asks) is int and min(bids, asks) > 0):
                book = (at, bid, ask)
    if not first or not last or first[0] >= start + timedelta(minutes=1) or last[0] < end - timedelta(minutes=1):
        return _missing('incomplete_window')
    prints = {
        'first_at': first[0].isoformat(), 'last_at': last[0].isoformat(),
        'first_price': first[1], 'last_price': last[1], 'print_count': count, 'observed_volume': volume,
    }
    movement = round((last[1] - first[1]) * 10000 / first[1], 4)
    if not book:
        return {**_missing('missing_book'), **prints, 'observed_print_return_bps': movement}
    quoted, bid, ask = book
    return {
        **prints, 'status': 'observed', 'return_bps': movement, 'book_at': quoted.isoformat(),
        'spread_bps': round((ask - bid) * 20000 / (ask + bid), 4),
    }


def opening_reactions(tape: Path, session: date, symbols: set[str], cutoff: datetime) -> dict[str, dict]:
    """Describe observed prints, never a fill, opening gap or event attribution."""
    if cutoff.utcoffset() is None:
        raise ValueError('expected aware cutoff')
    if not symbols:
        return {}
    start = xkrx().session_open(session.isoformat()).to_pydatetime()
    end = start + timedelta(minutes=5)
    if cutoff < end:
        return {s: {'status': 'pending', 'return_bps': None, 'spread_bps': None} for s in symbols}
    results = {s: _missing('incomplete_window') for s in symbols}
    try:
        with _snapshot(tape / f'krx-{session}.sqlite3') as db:
            if db is None:
                return {s: _missing('missing_tape') for s in symbols}
            # Tape v1 has no time index. Filter all requested symbols together before sorting.
            rows = db.execute("""
                SELECT symbol, source, observed_at, received_at, price, volume, cumulative_volume,
                       halted, bid, ask, bid_size, ask_size
                FROM observations
                WHERE received_at >= ? AND received_at < ? AND source IN ('H0STCNT0','H0STASP0')
                    AND symbol IN (SELECT value FROM json_each(?))
                ORDER BY symbol, observed_at, cumulative_volume, received_at, rowid
            """, (start.isoformat(), end.isoformat(), json.dumps(sorted(symbols))))
            for symbol, group in groupby(rows, key=itemgetter(0)):
                if symbol in symbols:
                    results[symbol] = _reaction(group, start, end)
    except (sqlite3.Error, OSError, ValueError):
        return {s: _missing('invalid_tape') for s in symbols}
    return results
