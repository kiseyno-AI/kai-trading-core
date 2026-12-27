"""Best-effort local KRX observations. Only the writer thread touches the filesystem."""

from __future__ import annotations

import json
import logging
import re
import shutil
import sqlite3
from datetime import UTC, datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path
from queue import Empty, Full, Queue
from threading import Event, Lock, Thread
from time import monotonic
from typing import Any

_LOG = logging.getLogger(__name__)
_KST = timezone(timedelta(hours=9))
_TRADE = 'H0STCNT0'
_BOOK = 'H0STASP0'
_BOOK_SOURCES = (_BOOK, 'rest_book')
_SOURCES = (_TRADE, *_BOOK_SOURCES, 'rest')
MAX_EXCHANGE_LEAD = timedelta(seconds=3)
_MAX_EXCHANGE_AGE = timedelta(seconds=30)
_BATCH = 512
_MIN_FREE_BYTES = 2 * 1024**3

# A trade frame can repeat after reconnect. Price and seconds alone cannot
# distinguish real same-second prints. Missing quantities stay observations.
_PRINT = """
    source = 'H0STCNT0' AND price > 0 AND volume > 0
    AND cumulative_volume >= volume AND COALESCE(halted, 0) = 0
"""
_SCHEMA = f"""
CREATE TABLE IF NOT EXISTS observations (
    source TEXT NOT NULL, symbol TEXT NOT NULL,
    observed_at TEXT, received_at TEXT NOT NULL, minute_kst TEXT,
    price INTEGER, bid INTEGER, ask INTEGER, bid_size INTEGER, ask_size INTEGER,
    volume INTEGER, cumulative_volume INTEGER, turnover INTEGER,
    strength REAL, vwap REAL, buy_volume INTEGER, sell_volume INTEGER,
    vi_reference INTEGER, halted INTEGER, depth TEXT, auction_price INTEGER
);
CREATE UNIQUE INDEX IF NOT EXISTS trade_sequence
    ON observations(symbol, cumulative_volume) WHERE {_PRINT};
CREATE VIEW IF NOT EXISTS minute_bars AS
WITH prints AS (
    SELECT symbol, minute_kst, price, volume, cumulative_volume,
           first_value(price) OVER w AS opening,
           last_value(price) OVER w AS closing
    FROM observations WHERE {_PRINT}
    WINDOW w AS (PARTITION BY symbol, minute_kst ORDER BY cumulative_volume
                 ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)
)
SELECT symbol, minute_kst, max(opening) AS open, max(price) AS high,
       min(price) AS low, max(closing) AS close, sum(volume) AS volume,
       total(price * volume) / total(volume) AS vwap, count(*) AS trade_count,
       max(cumulative_volume) - min(cumulative_volume - volume) - sum(volume) AS volume_gap
FROM prints GROUP BY symbol, minute_kst;
"""
_INSERT = 'INSERT INTO observations VALUES (' + ','.join(['?'] * 21) + ') ON CONFLICT DO NOTHING'


def _number(value: Any, *, fractional: bool = False, allow_zero: bool = False) -> int | float | None:
    if value is None or value == '':
        return None
    try:
        number = Decimal(str(value))
        if allow_zero and number.is_zero():
            return 0
        if number.is_finite() and 0 < number <= 2**63 - 1:
            if fractional:
                return float(number)
            if number == number.to_integral_value():
                return int(number)
    except InvalidOperation:
        pass
    return None


def _timestamp(value: Any) -> datetime:
    if not isinstance(value, datetime) or value.utcoffset() is None:
        raise ValueError('missing time zone')
    return value.astimezone(UTC)


def _row(event: dict[str, Any]) -> tuple[str, tuple[Any, ...]]:
    source, symbol = event['source'], event['symbol']
    if source not in _SOURCES or not re.fullmatch('[0-9A-Z]{6}', symbol):
        raise ValueError('unsupported observation')
    received = _timestamp(event['received_at'])
    session = received.astimezone(_KST).date()
    observed = minute = None
    if source != 'rest':
        observed = _timestamp(event['observed_at'])
        local = observed.astimezone(_KST)
        if local.date() != session or not -MAX_EXCHANGE_LEAD <= received - observed <= _MAX_EXCHANGE_AGE:
            raise ValueError('invalid exchange time')
        minute = local.replace(second=0, microsecond=0).isoformat()

    trade = event if source == _TRADE else {}
    price = _number(event.get('price')) if source not in _BOOK_SOURCES else None
    bid, ask = _number(event.get('bid')), _number(event.get('ask'))
    if bid and ask and bid > ask:
        bid = ask = None
    auction = _number(event.get('auction_price')) if source == _BOOK else None
    if not (price or bid or ask or auction or trade.get('halted') is True):
        raise ValueError('empty observation')
    depth = event.get('depth') if source in _BOOK_SOURCES else None
    levels = None
    if isinstance(depth, (tuple, list)) and 1 <= len(depth) <= 10 and all(
        isinstance(row, (tuple, list)) and len(row) == 4 for row in depth
    ):
        levels = json.dumps([[_number(v, allow_zero=i >= 2) for i, v in enumerate(row)] for row in depth], separators=(',', ':'))
    halted = trade.get('halted')
    return session.isoformat(), (
        source, symbol, observed.isoformat() if observed else None, received.isoformat(), minute,
        price, bid, ask, _number(event.get('bid_size')) if bid else None,
        _number(event.get('ask_size')) if ask else None,
        _number(trade.get('volume')), _number(trade.get('cumulative_volume')),
        _number(trade.get('turnover')), _number(trade.get('strength'), fractional=True, allow_zero=True),
        _number(trade.get('vwap'), fractional=True), _number(trade.get('buy_volume'), allow_zero=True),
        _number(trade.get('sell_volume'), allow_zero=True), _number(trade.get('vi_reference')),
        halted if isinstance(halted, bool) else None, levels, auction,
    )


class ResearchTape:
    """Lossy by design. A slow or unavailable SSD cannot slow the quote consumer."""

    def __init__(self, directory: str, *, capacity: int = 8192) -> None:
        self._directory = Path(directory)
        self._queue: Queue[dict[str, Any]] = Queue(maxsize=max(1, capacity))
        self._stop = Event()
        self._gate = Lock()
        self._thread: Thread | None = None
        self._counts = dict(written=0, invalid=0, duplicates=0, dropped=0, write_errors=0)

    def start(self) -> None:
        with self._gate:
            if self._thread and self._thread.is_alive():
                return
            self._stop.clear()
            self._thread = Thread(target=self._run, name='krx-research-tape', daemon=True)
            self._thread.start()

    def offer(self, event: dict[str, Any]) -> None:
        with self._gate:
            if self._stop.is_set() or self._thread is None or not self._thread.is_alive():
                self._counts['dropped'] += 1
                return
            try:
                self._queue.put_nowait(event)
            except Full:
                self._counts['dropped'] += 1

    def stop(self) -> None:
        with self._gate:
            self._stop.set()
            thread = self._thread
        if thread and thread.is_alive():
            thread.join(timeout=2)
            if thread.is_alive():
                _LOG.warning(
                    'KRX tape shutdown timed out (queued=%d), pending and in-flight observations may be lost',
                    self._queue.qsize(),
                )

    def stats(self) -> dict[str, int | bool]:
        with self._gate:
            return {
                **self._counts, 'queued': self._queue.qsize(),
                'running': bool(self._thread and self._thread.is_alive()),
            }

    def _batch(self) -> dict[str, list[tuple[Any, ...]]]:
        result: dict[str, list[tuple[Any, ...]]] = {}
        deadline = monotonic() + 0.25
        for _ in range(_BATCH):
            try:
                timeout = 0.0 if self._stop.is_set() else max(0.0, deadline - monotonic())
                event = self._queue.get(timeout=timeout)
            except Empty:
                break
            try:
                day, row = _row(event)
                result.setdefault(day, []).append(row)
            except (TypeError, KeyError, ValueError, OverflowError, InvalidOperation):
                with self._gate:
                    self._counts['invalid'] += 1
            if monotonic() >= deadline:
                break
        return result

    def _run(self) -> None:
        db = None
        active = None
        degraded = False
        try:
            while not self._stop.is_set() or not self._queue.empty():
                for day, rows in self._batch().items():
                    try:
                        directory = self._directory
                        if not directory.is_absolute() or not directory.is_dir():
                            raise OSError('expected an existing absolute directory')
                        if shutil.disk_usage(directory).free < _MIN_FREE_BYTES:
                            raise OSError('insufficient free space')
                        if day != active or db is None:
                            if db is not None:
                                db.close()
                            path = directory / f'krx-{day}.sqlite3'
                            if path.is_symlink():
                                raise OSError('invalid archive path')
                            path.touch(mode=0o600, exist_ok=True)
                            db = sqlite3.connect(path, timeout=0.25)
                            db.execute('PRAGMA journal_mode=WAL')
                            db.execute('PRAGMA synchronous=NORMAL')
                            if db.execute('PRAGMA user_version').fetchone()[0] not in (0, 1):
                                raise ValueError('unsupported tape schema')
                            db.executescript(_SCHEMA)
                            db.execute('PRAGMA user_version=1')
                            active = day
                        before = db.total_changes
                        with db:
                            db.executemany(_INSERT, rows)
                        written = db.total_changes - before
                        with self._gate:
                            self._counts['written'] += written
                            self._counts['duplicates'] += len(rows) - written
                        degraded = False
                    except (sqlite3.Error, OSError, ValueError, OverflowError) as exc:
                        if db is not None:
                            db.close()
                            db = None
                        with self._gate:
                            self._counts['dropped'] += len(rows)
                            self._counts['write_errors'] += 1
                        if not degraded:
                            degraded = True
                            _LOG.warning('KRX research tape unavailable (%s)', type(exc).__name__)
                        self._stop.wait(1.0)
        finally:
            if db is not None:
                db.close()
