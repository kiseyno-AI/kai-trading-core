"""Validate official snapshot identities before publishing any separate research rows."""

from __future__ import annotations

import hashlib
import json
import re
import sqlite3
from datetime import date
from decimal import Decimal
from pathlib import Path

from . import access
from .access import PATHS

MAX_BYTES = 16 * 1024 * 1024
_NUMERIC = re.compile(r'(?:[0-9]+|[0-9]{1,3}(?:,[0-9]{3})+)(?:\.[0-9]+)?')
_INDEX_NAMES = {'kospi-index': {'KOSPI', '코스피'}, 'kosdaq-index': {'KOSDAQ', '코스닥'}}


def _number(value: str | None, *, fractional: bool = False) -> int | float | None:
    if value in (None, '', '-'):
        return None
    if not isinstance(value, str) or len(value) > 32 or not _NUMERIC.fullmatch(value):
        raise ValueError('invalid numeric field')
    n = Decimal(value.replace(',', ''))
    if n > 2**63 - 1 or (not fractional and n != n.to_integral_value()):
        raise ValueError('invalid magnitude or precision')
    return float(n) if fractional else int(n)


class ProviderDenial(access.Refused):
    def __init__(self, code: int):
        self.code = code
        super().__init__(f'provider denial {code}')


def validated_rows(raw: bytes, day: date, market: str) -> list[tuple]:
    payload = json.loads(raw)
    # Some gateways wrap a refusal inside a successful HTTP exchange.
    if isinstance(payload, dict) and str(payload.get('respCode')) in {'401', '403', '429'}:
        raise ProviderDenial(int(payload['respCode']))
    rows = payload.get('OutBlock_1') if isinstance(payload, dict) else None
    if not isinstance(rows, list) or not rows:
        raise ValueError('empty or invalid KRX result')
    index = market in _INDEX_NAMES
    fields = ('OPNPRC_IDX', 'HGPRC_IDX', 'LWPRC_IDX', 'CLSPRC_IDX') if index else (
        'TDD_OPNPRC', 'TDD_HGPRC', 'TDD_LWPRC', 'TDD_CLSPRC',
    )
    expected = day.strftime('%Y%m%d')
    digest = hashlib.sha256(raw).hexdigest()
    source = PATHS[market].split('/')[1]
    seen = set()
    records = []
    for row in rows:
        if not isinstance(row, dict) or row.get('BAS_DD') != expected:
            raise ValueError('wrong session')
        code = row.get('IDX_NM' if index else 'ISU_CD')
        if not isinstance(code, str) or not code.strip() or code in seen:
            raise ValueError('invalid or duplicate identity')
        seen.add(code)
        name = code if index else row.get('ISU_NM')
        if not index:
            if not re.fullmatch('[0-9A-Z]{6}', code) or not isinstance(name, str) or not name.strip():
                raise ValueError('invalid symbol')
            if market == 'etf':
                if 'NAV' not in row:
                    raise ValueError('missing ETF field')
            elif str(row.get('MKT_NM', '')).upper().split(' ')[0] != market.upper():
                raise ValueError('wrong market')
        o, h, low, close = (_number(row.get(f), fractional=index) for f in fields)
        volume, turnover, shares, cap = (
            _number(row.get(f)) for f in ('ACC_TRDVOL', 'ACC_TRDVAL', 'LIST_SHRS', 'MKTCAP')
        )
        if close is None:
            raise ValueError('missing close')
        usable = bool(volume and o and h and low and low <= min(o, close) <= max(o, close) <= h)
        records.append((market, day.isoformat(), code, name, o, h, low, close, volume, turnover,
                        shares, cap, source, usable, digest))
    if index and not seen.intersection(_INDEX_NAMES[market]):
        raise ValueError('missing primary index')
    return records


def read_snapshot(path: Path, day: date, market: str) -> list[tuple]:
    access.approval().require(access.now().date(), market)
    if path.is_symlink() or not path.is_file() or path.stat().st_size > MAX_BYTES:
        raise ValueError('unsafe snapshot')
    return validated_rows(path.read_bytes(), day, market)


def import_openapi(db: sqlite3.Connection, root: Path) -> dict[str, int]:
    """Import data only. The caller controls the transaction and snapshot lifecycle."""
    today = access.now().date()
    access.approval().require(today)
    base = root / 'krx-openapi'
    if not root.is_dir() or root.is_symlink() or not base.is_dir() or base.is_symlink():
        raise ValueError('invalid archive directory')
    db.execute("""
        CREATE TABLE IF NOT EXISTS openapi_bars (
            market TEXT, day TEXT, symbol TEXT, name TEXT,
            open NUMERIC, high NUMERIC, low NUMERIC, close NUMERIC,
            volume INTEGER, turnover INTEGER, listed_shares INTEGER, market_cap INTEGER,
            source TEXT, usable INTEGER, file_sha256 TEXT,
            PRIMARY KEY (market, day, symbol)
        )
    """)
    counts = dict(files=0, rows=0, usable=0)
    for folder in sorted(base.iterdir()):
        if folder.is_symlink() or not folder.is_dir():
            raise ValueError('expected session directory')
        day = date.fromisoformat(folder.name)
        if day.isoformat() != folder.name or not date(2010, 1, 4) <= day < today or day.weekday() >= 5:
            raise ValueError('invalid session directory')
        for path in sorted(folder.glob('*.json')):
            if path.stem not in PATHS:
                raise ValueError('unknown market')
            rows = read_snapshot(path, day, path.stem)
            db.executemany('INSERT INTO openapi_bars VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)', rows)
            counts['files'] += 1
            counts['rows'] += len(rows)
            counts['usable'] += sum(row[-2] for row in rows)
    if not counts['rows']:
        raise ValueError('no KRX files')
    return counts
