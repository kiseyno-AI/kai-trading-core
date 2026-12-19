"""Import authorized CSV snapshots. Consumers must read revisions through as_of.

known_at is the earliest verified public availability of that specific revision.
Use a stable source and a unique per-action event_id across corrections. Action values are KRW per
share for cash dividends / delisting settlements or shares per former share
for stock splits / share issues. A blank value means unknown. Decimal text preserves source precision.
"""

from __future__ import annotations

import csv
from datetime import UTC, date, datetime
from decimal import Decimal
from hashlib import sha256
from io import StringIO
from pathlib import Path
import re
import sqlite3
from zoneinfo import ZoneInfo

from app.market.symbol_codes import is_canonical_krx_short_code


_COLUMNS = {
    'actions': 'event_id,symbol,event,effective_date,index_code,value,known_at,source',
    'industry': 'industry,series,observation_date,value,unit,known_at,source',
    'consensus': 'symbol,metric,period_end,value,unit,known_at,source',
}
_IDENTITY = {
    'actions': 'source,event_id',
    'industry': 'source,industry,series,observation_date',
    'consensus': 'source,symbol,metric,period_end',
}
_INDEX = {'index_add', 'index_remove'}
_SHARES = {'stock_split', 'reverse_split', 'bonus_issue', 'rights_issue'}
_CASH = {'delisting_settlement', 'cash_dividend'}
_EVENTS = _INDEX | _SHARES | _CASH | {
    'listing', 'delisting', 'suspension', 'resumption', 'management_add', 'management_remove',
    'ex_dividend', 'demerger', 'merger', 'capital_reduction',
}
_KST = ZoneInfo('Asia/Seoul')
_MAX_BYTES = 64 * 1024 * 1024


def _instant(stamp: datetime) -> str:
    if stamp.utcoffset() is None:
        raise ValueError('timezone required')
    return stamp.astimezone(UTC).isoformat(timespec='microseconds')


def _validate(row: dict[str, str]) -> None:
    if any(not v and k not in {'index_code', 'value'} for k, v in row.items()):
        raise ValueError('missing required field')
    if 'symbol' in row and not is_canonical_krx_short_code(row['symbol']):
        raise ValueError('invalid stock code')
    for field in ('period_end', 'effective_date', 'observation_date'):
        if field in row and date.fromisoformat(row[field]).isoformat() != row[field]:
            raise ValueError('invalid date')
    stamp = row['known_at']
    if not re.fullmatch(
        r'[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}'
        r'(?:\.[0-9]{1,6})?(?:Z|[+-](?:[01][0-9]|2[0-3]):[0-5][0-9])', stamp,
    ):
        raise ValueError('invalid release time')
    row['known_at'] = _instant(datetime.fromisoformat(stamp))
    if row['value'] and not re.fullmatch(r'[+-]?[0-9]+(?:\.[0-9]+)?', row['value']):
        raise ValueError('expected a decimal or blank')
    if 'event' in row:
        event = row['event']
        if event not in _EVENTS or (event in _INDEX) != bool(row['index_code']):
            raise ValueError('invalid event or index')
        if row['value']:
            value = Decimal(row['value'])
            if not ((event in _SHARES and value > 0) or (event in _CASH and value >= 0)):
                raise ValueError('invalid event value')


def import_supplements(db: sqlite3.Connection, root: Path) -> dict[str, int]:
    """Populate fresh archive tables in the caller's transaction, without network access."""
    if root.is_symlink() or not root.is_dir():
        raise ValueError('expected a local directory')
    counts = dict.fromkeys(_COLUMNS, 0)
    for kind, header in _COLUMNS.items():
        fields = header.split(',')
        schema = ','.join(f'{name} TEXT' for name in fields)
        db.execute(f'CREATE TABLE {kind} ({schema}, file_sha256 TEXT NOT NULL, '
                   f'PRIMARY KEY ({_IDENTITY[kind]},known_at)) WITHOUT ROWID')
        path = root / f'{kind}.csv'
        if path.is_symlink():
            raise ValueError('symlinked input')
        if not path.exists():
            continue
        if not path.is_file():
            raise ValueError('expected a regular CSV')
        with path.open('rb') as stream:
            raw = stream.read(_MAX_BYTES + 1)
        if len(raw) > _MAX_BYTES:
            raise ValueError('expected a CSV up to 64 MiB')
        digest = sha256(raw).hexdigest()
        reader = csv.reader(StringIO(raw.decode('utf-8-sig'), newline=''), strict=True)
        if next(reader, None) != fields:
            raise ValueError(f'unexpected header in {path.name}')
        placeholders = ','.join('?' for _ in range(len(fields) + 1))
        for values in reader:
            if len(values) != len(fields) or any(not text.isprintable() for text in values):
                raise ValueError(f'malformed {path.name} row {reader.line_num}')
            row = dict(zip(fields, (text.strip() for text in values)))
            _validate(row)
            db.execute(f'INSERT INTO {kind} VALUES ({placeholders})',
                       [v or None for v in row.values()] + [digest])
            counts[kind] += 1
    if not any(counts.values()):
        raise ValueError('no supplement rows')
    return counts


def as_of(db: sqlite3.Connection, kind: str, cutoff: datetime):
    """Yield only the latest revision known by the given aware instant."""
    moment = _instant(cutoff)
    identity = _IDENTITY[kind]
    # Rank before checking effective dates. A postponement supersedes the prior
    # notice immediately, even before the replacement event becomes effective.
    dates = {'actions': 'effective_date', 'industry': 'observation_date'}
    clause = f'AND {dates[kind]} <= :day' if kind in dates else ''
    params = dict(moment=moment, day=cutoff.astimezone(_KST).date().isoformat())
    cursor = db.cursor()
    cursor.row_factory = sqlite3.Row
    for row in cursor.execute(f'''
        SELECT {_COLUMNS[kind]}, file_sha256 FROM (
            SELECT *, row_number() OVER (
                PARTITION BY {identity} ORDER BY known_at DESC
            ) AS revision FROM {kind} WHERE known_at <= :moment
        ) WHERE revision = 1 {clause}
    ''', params):
        item = dict(row)
        if item['value'] is not None:
            item['value'] = Decimal(item['value'])
        yield item
