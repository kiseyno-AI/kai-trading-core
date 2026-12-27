"""Read paired KRX quotes from the local research tape in receipt order."""

import sqlite3
from collections.abc import Iterator
from contextlib import closing, contextmanager
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path

from app.krx_archive.execution_evidence import MAX_BOOK_AGE, read_closed_tape
from app.market.session import KRX_EXCHANGE_CALENDAR


@dataclass(frozen=True, slots=True)
class Book:
    symbol: str
    as_of: datetime
    received: datetime
    bid: int
    ask: int
    bid_size: int
    ask_size: int


@contextmanager
def _reader(path: Path) -> Iterator[sqlite3.Connection | None]:
    # Closed WAL-mode files gain empty sidecars even in mode=ro. Reuse the
    # sealed reader there, but never use immutable=1 to read an active WAL.
    if not path.with_name(path.name + '-wal').exists():
        with read_closed_tape(path) as db:
            yield db
        return
    uri = path.absolute().as_uri() + '?mode=ro'
    with closing(sqlite3.connect(uri, uri=True, timeout=1)) as db:
        db.execute('PRAGMA query_only=ON')
        db.execute('PRAGMA trusted_schema=OFF')
        if db.execute('PRAGMA user_version').fetchone() != (1,):
            raise ValueError('unsupported KRX tape version')
        yield db


def books(root: Path, session: str, symbols: set[str], *, as_of: datetime) -> Iterator[Book]:
    """Stream only what was observable by the cutoff, including committed WAL rows."""
    if date.fromisoformat(session).isoformat() != session or as_of.utcoffset() is None:
        raise ValueError('expected a session date and timezone-aware cutoff')
    path = root / f'krx-{session}.sqlite3'
    if root.is_symlink() or path.is_symlink():
        raise ValueError('expected a local KRX tape')
    if not symbols or not path.is_file():
        return
    opened = KRX_EXCHANGE_CALENDAR.session_open(session).to_pydatetime()
    auction = KRX_EXCHANGE_CALENDAR.session_close(session).to_pydatetime() - timedelta(minutes=10)
    with _reader(path) as db:
        if db is None:
            return
        placeholders = ','.join('?' for _ in symbols)
        for symbol, observed, received, *levels in db.execute(
            f"""SELECT symbol, observed_at, received_at, bid, ask, bid_size, ask_size
                FROM observations WHERE symbol IN ({placeholders})
                AND source IN ('H0STASP0', 'H0STCNT0')
                  AND (halted = 0 OR (source='H0STASP0' AND halted IS NULL))
                  AND bid > 0 AND ask > bid AND bid_size > 0 AND ask_size > 0
                ORDER BY received_at, rowid""",
            tuple(symbols),
        ):
            try:
                at = datetime.fromisoformat(observed)
                seen = datetime.fromisoformat(received)
            except (ValueError, TypeError):
                continue
            # ResearchTape writes both stamps in UTC so receipt order is lexical.
            if at.utcoffset() != timedelta(0) or seen.utcoffset() != timedelta(0):
                continue
            if (
                opened <= at <= seen < auction
                and seen <= as_of
                and seen - at <= MAX_BOOK_AGE
                and all(type(n) is int for n in levels)
            ):
                yield Book(symbol, at, seen, *levels)
