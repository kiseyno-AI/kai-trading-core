"""Preserve dated trading restrictions from a local Core COPY backup."""

from __future__ import annotations

import re
import sqlite3
from collections.abc import Callable, Iterable
from datetime import date, datetime, time

from .times import source_time


_FLAGS = (
    'is_management_item', 'is_investment_caution', 'is_short_overheated',
    'is_short_sale_overheated', 'is_vi_triggered', 'is_dishonest_disclosure', 'is_trade_halted',
)
_BOOLEAN = {'t': 1, 'f': 0, None: None}
_LABELS = (
    'market_code', 'market_warning_code', 'market_warning_name', 'short_overheat_class_code', 'vi_class_code',
)


def import_risk(
    db: sqlite3.Connection, rows: Callable[[str], Iterable[dict[str, str | None]]],
) -> dict[str, int]:
    """Only expose each observation from its latest known source timestamp."""
    instruments = {str(key): code for key, code in db.execute('SELECT symbol_id,symbol FROM instruments')}
    fields = [f'{key} TEXT' for key in _LABELS] + [f'{key} INTEGER' for key in _FLAGS]
    db.execute(f"""CREATE TABLE IF NOT EXISTS risk_snapshots(
        symbol TEXT NOT NULL, market_date TEXT NOT NULL, source TEXT NOT NULL,
        captured_at TEXT NOT NULL, available_at TEXT NOT NULL, {','.join(fields)},
        PRIMARY KEY(symbol,market_date,source,captured_at,available_at)) WITHOUT ROWID""")
    params = ','.join('?' for _ in range(5 + len(fields)))
    statement = f'INSERT INTO risk_snapshots VALUES ({params}) ON CONFLICT DO NOTHING'
    counts = {'risk_snapshots': 0, 'skipped': 0}
    for row in rows('daily_market_risk_snapshots'):
        try:
            symbol = instruments[row['symbol_id']]
            source = row['source']
            if not re.fullmatch('[0-9A-Z]{6}', symbol) or not source or not source.strip():
                raise ValueError('invalid observation identity')
            day = date.fromisoformat(row['market_date'])
            captured = source_time(row['captured_at'])
            latest = max(
                captured, datetime.combine(day, time.min, tzinfo=captured.tzinfo),
                *(source_time(row[k]) for k in ('created_at', 'updated_at') if row.get(k) is not None),
            )
            flags = tuple(_BOOLEAN[row.get(k)] for k in _FLAGS)
        except (ValueError, TypeError, KeyError, OverflowError):
            counts['skipped'] += 1
            continue
        identity = (symbol, day.isoformat(), source, captured.isoformat(), latest.isoformat())
        labels = tuple(row.get(k) for k in _LABELS)
        counts['risk_snapshots'] += db.execute(statement, identity + labels + flags).rowcount
    return counts
