"""Read paired KRX quotes from the local research tape in receipt order."""

import json
import logging
import sqlite3
from collections import defaultdict
from collections.abc import Iterable, Iterator
from contextlib import closing, contextmanager
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from heapq import merge
from operator import itemgetter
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
    pressure: bool | None = None
    source: str = 'H0STCNT0'
    interrupted: bool = False


def _pressure(history, second):
    """Three strictly prior receipt snapshots, with no more than five seconds of staleness."""

    def prior(end):
        for s in range(end - 1, end - 6, -1):
            if s in history:
                return s, history[s]
        return None

    a, b, c = (prior(second - offset) for offset in (120, 60, 0))
    if not a or not b or not c:
        return None
    start, mid, last = a[1], b[1], c[1]
    for left, right in ((start, mid), (mid, last)):
        buys, sells, volume, value = (right[i] - left[i] for i in range(4))
        if min(buys, sells) < 0 or min(volume, value) <= 0 or buys + sells != volume:
            return None
    active_buying = last[0] - mid[0] > last[1] - mid[1]
    turnover_rising = (last[3] - mid[3]) * (b[0] - a[0]) > (mid[3] - start[3]) * (c[0] - b[0])
    depth_improving = last[4] * mid[5] > mid[4] * last[5]
    return active_buying and (turnover_rising or depth_improving)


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


def _events(row):
    channels = row.get('channel_events')
    if isinstance(channels, dict):
        yield from channels.values()
    if not isinstance(row.get('events'), list):
        return
    for event in row['events']:
        if isinstance(event, dict):
            yield event
            updates = event.get('updates')
            if isinstance(updates, dict) and isinstance(updates.get('channel_events'), dict):
                yield from updates['channel_events'].values()


def _canonical(stamp: str) -> str:
    value = datetime.fromisoformat(stamp)
    if value.tzinfo is None:
        raise ValueError('missing observation offset')
    return value.astimezone(UTC).isoformat()


def _ledger_rows(ledger: Path, session: str, symbols: set[str]):
    # Pending plans retain asks, open plans retain bids (including prior days'
    # positions). Only the exact same confirmed REST response can join them.
    pairs: dict[tuple[str, str, str], dict[str, set[tuple[int, int]]]] = defaultdict(
        lambda: {'ask': set(), 'bid': set()}
    )
    skipped = 0
    for path in ledger.glob('????-??-??/*.json'):
        if path.parent.name > session or path.parent.is_symlink() or path.is_symlink():
            continue
        try:
            raw = path.read_bytes()
            if session.encode() not in raw or b'kis_orderbook_rest_confirmed' not in raw:
                continue
            row = json.loads(raw)
        except (OSError, ValueError):
            skipped += 1
            continue
        if not isinstance(row, dict) or row.get('market_date') != path.parent.name:
            continue
        symbol = row.get('symbol')
        if not isinstance(symbol, str) or symbol not in symbols:
            continue
        for event in _events(row):
            if not isinstance(event, dict) or event.get('source') != 'kis_orderbook_rest_confirmed':
                continue
            kind, price, size = event.get('kind'), event.get('price'), event.get('size')
            at, seen = event.get('price_as_of'), event.get('price_received_at')
            if (
                kind in ('ask', 'bid') and isinstance(at, str) and at.startswith(session)
                and isinstance(seen, str) and seen.startswith(session)
                and isinstance(price, str) and len(price) <= 19 and price.isascii() and price.isdecimal()
                and type(size) is int and size > 0
            ):
                try:
                    # Match the tape writer's canonical UTC representation before sorting.
                    pairs[_canonical(seen), symbol, _canonical(at)][kind].add((int(price), size))
                except (ValueError, OverflowError):
                    continue
    if skipped:
        logging.getLogger(__name__).warning('For session %s skipped %d unreadable ledger files', session, skipped)
    for (seen, symbol, at), sides in sorted(pairs.items()):
        if len(sides['ask']) == len(sides['bid']) == 1:
            ask, ask_size = next(iter(sides['ask']))
            bid, bid_size = next(iter(sides['bid']))
            if 0 < bid < ask:
                yield symbol, at, seen, True, bid, ask, bid_size, ask_size, 'ledger_rest_book'


def books(
    root: Path, session: str, symbols: set[str], *, as_of: datetime, with_pressure=False, ledger: Path | None = None,
) -> Iterator[Book]:
    """Replay WS quotes by receipt. Pass the paper-ledger root to include confirmed REST books."""
    if date.fromisoformat(session).isoformat() != session or as_of.utcoffset() is None:
        raise ValueError('expected a session date and timezone-aware cutoff')
    path = root / f'krx-{session}.sqlite3'
    if root.is_symlink() or path.is_symlink() or (ledger is not None and ledger.is_symlink()):
        raise ValueError('expected a local KRX tape')
    if not symbols or (not path.is_file() and ledger is None):
        return
    opened = KRX_EXCHANGE_CALENDAR.session_open(session).to_pydatetime()
    auction = KRX_EXCHANGE_CALENDAR.session_close(session).to_pydatetime() - timedelta(minutes=10)
    with _reader(path) as db:
        placeholders = ','.join('?' for _ in symbols)
        history: dict[str, dict[int, tuple]] = {}
        last_time: dict[str, datetime] = {}
        rows: Iterable[tuple] = () if db is None else db.execute(
            f"""SELECT symbol, observed_at, received_at,
                       (halted = 0 OR (source IN ('H0STASP0', 'rest_book') AND halted IS NULL)),
                       bid, ask, bid_size, ask_size, source, buy_volume, sell_volume, cumulative_volume, turnover
                FROM observations WHERE symbol IN ({placeholders})
                  AND (source IN ('H0STASP0', 'H0STCNT0') OR (? AND source='rest_book'))
                ORDER BY received_at, source='rest_book', rowid""",
            (*symbols, ledger is not None),
        )
        receipt = None
        at_receipt: set[tuple[str, datetime]] = set()
        if ledger is not None:
            rows = merge(rows, _ledger_rows(ledger, session, symbols), key=itemgetter(2))
        interrupted: set[str] = set()
        for symbol, observed, received, active, *values in rows:
            try:
                at = datetime.fromisoformat(observed)
                seen = datetime.fromisoformat(received)
            except (ValueError, TypeError):
                continue
            levels = values[:4]
            # ResearchTape writes both stamps in UTC so receipt order is lexical.
            if at.utcoffset() != timedelta(0) or seen.utcoffset() != timedelta(0):
                continue
            if not (opened <= seen < auction and seen <= as_of):
                continue
            if not (active and opened <= at <= seen and seen - at <= MAX_BOOK_AGE
                    and all(type(n) is int and n > 0 for n in levels) and levels[0] < levels[1]):
                # Non-tradable observations break persistence but cannot provide a fill price.
                interrupted.add(symbol)
                continue
            source = values[4]
            if ledger is not None:
                # At equal receipt times prefer WS, then the tape, then the ledger.
                if receipt != seen:
                    receipt = seen
                    at_receipt.clear()
                if source in ('rest_book', 'ledger_rest_book') and (symbol, at) in at_receipt:
                    continue
                at_receipt.add((symbol, at))
            pressure = None
            if with_pressure and at >= last_time.get(symbol, at):
                last_time[symbol] = at
                recent = history.setdefault(symbol, {})
                sec = int(seen.timestamp())
                while recent and next(iter(recent)) < sec - 125:
                    del recent[next(iter(recent))]
                pressure = _pressure(recent, sec)
                if source == 'H0STCNT0' and all(type(n) is int and n >= 0 for n in values[5:]):
                    recent[sec] = (*values[5:], *levels[2:])
            yield Book(symbol, at, seen, levels[0], levels[1], levels[2], levels[3],
                       pressure, source, ledger is not None and symbol in interrupted)
            interrupted.discard(symbol)
