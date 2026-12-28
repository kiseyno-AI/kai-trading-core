"""Replay archived decisions and KRX books locally. This command has no trade or agent path."""
from __future__ import annotations

import argparse
import json
import sqlite3
from collections import defaultdict
from collections.abc import Iterator
from contextlib import closing, contextmanager
from datetime import UTC, date, datetime
from pathlib import Path
from zoneinfo import ZoneInfo

from app.analytics.agent_comparison import (
    HORIZONS,
    Book,
    Candidate,
    compare,
    entry_window,
    mark_window,
    sessions_for,
    valid_book,
)
from app.analytics.agent_comparison_inputs import Signal, load_signals
from app.krx_archive.execution_evidence import read_closed_tape
from app.market.session import KRX_EXCHANGE_CALENDAR as CALENDAR

KST = ZoneInfo('Asia/Seoul')


@contextmanager
def _reader(path: Path) -> Iterator[sqlite3.Connection | None]:
    # A live WAL may contain committed observations missing from the base file.
    wal, shm = (Path(str(path) + suffix) for suffix in ('-wal', '-shm'))
    if any(p.is_symlink() for p in (path, wal, shm)):
        raise ValueError('unexpected tape link')
    if not wal.exists():
        with read_closed_tape(path) as db:
            yield db
        return
    if not shm.is_file() or not wal.is_file() or not path.is_file():
        raise ValueError('unavailable WAL snapshot')
    with closing(sqlite3.connect(path.absolute().as_uri() + '?mode=ro', uri=True, timeout=1)) as db:
        db.execute('PRAGMA trusted_schema=OFF')
        db.execute('PRAGMA query_only=ON')
        db.execute('BEGIN')
        if db.execute('PRAGMA user_version').fetchone() != (1,):
            raise ValueError('unsupported tape version')
        yield db


def _books(root: Path, day: date, symbols: set[str], as_of: datetime) -> tuple[dict, dict]:
    opening, closing = entry_window(day), mark_window(day)
    entries: dict[str, Book] = {}
    marks: dict[str, Book] = {}
    with _reader(root / f'krx-{day}.sqlite3') as db:
        if db is None:
            return entries, marks
        # ResearchTape serializes received_at in UTC. Filter on both clocks again below.
        rows = db.execute("""
            SELECT symbol, observed_at, received_at, bid, ask, bid_size, ask_size
            FROM observations
            WHERE ((received_at >= ? AND received_at < ?) OR (received_at >= ? AND received_at < ?))
              AND ((source IN ('H0STASP0', 'rest_book') AND halted IS NULL)
                   OR (source='H0STCNT0' AND halted=0))
            ORDER BY received_at, source='rest_book', rowid
        """, tuple(t.isoformat() for t in (*opening, *closing)))
        for symbol, quoted, received, bid, ask, bid_size, ask_size in rows:
            if symbol not in symbols:
                continue
            try:
                at, seen = datetime.fromisoformat(quoted), datetime.fromisoformat(received)
            except (ValueError, TypeError):
                continue
            if seen.utcoffset() is None or seen > as_of:
                continue
            book = Book(at, seen, bid, ask, bid_size, ask_size, symbol)
            if symbol not in entries and valid_book(book, symbol, opening):
                entries[symbol] = book
            if symbol not in marks and valid_book(book, symbol, closing):
                marks[symbol] = book
    return entries, marks


def session_books(
    tape: Path, day: date, symbols: set[str], as_of: datetime, *, supplement: Path | None,
) -> tuple[dict, dict]:
    entries, marks = _books(tape, day, symbols, as_of)
    if supplement is not None:
        from app.analytics.agent_book_capture import captured_books

        for slot, target in (('entry', entries), ('mark', marks)):
            for code, book in captured_books(supplement, day, slot, as_of).items():
                if code in symbols and (code not in target or book.received < target[code].received):
                    target[code] = book
    return entries, marks


def replay(
    signals: list[Signal], tape: Path, as_of: datetime, *,
    supplement: Path | None = None, offsets: dict[date, int] | None = None,
) -> dict:
    if as_of.utcoffset() is None or tape.is_symlink() or not tape.is_dir():
        raise ValueError('expected an aware cutoff and local tape directory')
    required: dict[date, set[str]] = defaultdict(set)
    by_role: dict[str, list[Signal]] = defaultdict(list)
    for signal in signals:
        if signal.decision_at > as_of or CALENDAR.session_open(str(signal.session)) > as_of:
            continue
        by_role[signal.role].append(signal)
        for day in sessions_for(signal.session, max(HORIZONS[signal.role])):
            if entry_window(day)[0] > as_of:
                break
            required[day].add(signal.symbol)

    books = {day: session_books(tape, day, symbols, as_of, supplement=supplement)
             for day, symbols in sorted(required.items())}
    entries = {(day, code): book for day, (opening, _) in books.items() for code, book in opening.items()}
    marks = {(day, code): book for day, (_, closing) in books.items() for code, book in closing.items()}
    results = {}
    coverage = {}
    for role, horizons in HORIZONS.items():
        pool = by_role[role]
        coverage[role] = {
            'signals': len(pool), 'entries': sum((s.session, s.symbol) in entries for s in pool),
        }
        for horizon in horizons:
            candidates = [
                Candidate(s.symbol, s.session, s.decision_at, s.numeric, s.eod, s.technical, s.fundamental,
                          s.decider, entries.get((s.session, s.symbol)),
                          tuple(marks.get((d, s.symbol)) for d in sessions_for(s.session, horizon)))
                for s in pool if offsets is None or offsets[s.session] % horizon == 0
            ]
            results[f'{role}/{horizon}'] = compare(candidates, role=role, horizon=horizon, as_of=as_of)
    return {'mode': 'paper_only', 'coverage': coverage, 'comparisons': results}


def snapshot_signals(first: date, last: date, diagnostics: dict[str, int]) -> list[Signal]:
    from app.db import isolated_engine

    with isolated_engine.begin() as conn:
        conn.exec_driver_sql('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY')
        conn.exec_driver_sql("SET LOCAL statement_timeout='5s'")
        conn.exec_driver_sql("SET LOCAL lock_timeout='500ms'")
        if conn.exec_driver_sql('SHOW transaction_read_only').scalar_one() != 'on':
            raise ValueError('source is writable')
        return load_signals(conn, first=first, last=last, diagnostics=diagnostics)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--tape', type=Path, required=True)
    parser.add_argument('--first', type=date.fromisoformat, required=True)
    parser.add_argument('--last', type=date.fromisoformat, required=True)
    parser.add_argument('--as-of', type=datetime.fromisoformat)
    args = parser.parse_args()
    now = datetime.now(UTC)
    cutoff = args.as_of or now
    if cutoff.utcoffset() is None or cutoff > now or args.last > cutoff.astimezone(KST).date():
        parser.error('expected a fully historical range and aware cutoff')
    if not 0 <= (args.last - args.first).days <= 365:
        parser.error('expected at most one year of entry sessions')

    diagnostics: dict[str, int] = {}
    signals = snapshot_signals(args.first, args.last, diagnostics)
    result = replay(signals, args.tape, cutoff)
    result['input_diagnostics'] = diagnostics
    print(json.dumps(result, ensure_ascii=False, allow_nan=False))


if __name__ == '__main__':
    main()
