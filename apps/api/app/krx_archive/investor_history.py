"""Offline import of National Pension Service year-end Korean equity holdings."""

from __future__ import annotations

import argparse
import csv
from datetime import date, timedelta
from hashlib import sha256
from io import StringIO
import os
from pathlib import Path
import re
import sqlite3

from .history import build


def _read(path: Path) -> bytes:
    if path.is_symlink() or not path.is_file() or path.stat().st_size > 1024**2:
        raise ValueError('expected a regular local file up to 1 MiB')
    return path.read_bytes()


def _import(db, releases):
    db.execute('''CREATE TABLE pension_holdings(
        period_end TEXT, published_on TEXT, available_date TEXT, reported_name TEXT,
        value_100m_krw INTEGER NOT NULL, portfolio_pct REAL, ownership_pct REAL NOT NULL,
        file_sha256 TEXT NOT NULL, PRIMARY KEY(period_end, reported_name)) WITHOUT ROWID''')
    counts = {}
    for period, published, expected, digest, raw in releases:
        available = (published + timedelta(days=1)).isoformat()
        rows = csv.reader(StringIO(raw.decode('cp949'), newline=''), strict=True)
        header = next(rows, [])
        if header not in (
            ['번호', '종목명', '평가액(억 원)', '자산군 내 비중(퍼센트)', '지분율(퍼센트)'],
            ['번호', '종목명', '평가액(억원)', '자산군 내 비중(%)', '지분율(%)'],
            ['번호', '종목명', '평가액(억원)', '자산군 내 비중', '지분율(%)'],
        ):
            raise ValueError('unsupported NPS holdings columns')
        count = 0
        for _, name, amount, weight, ownership in rows:
            if not (name.strip() and name.isprintable() and re.fullmatch('[0-9]{1,16}', amount)
                    and all(re.fullmatch(r'[0-9]+(?:\.[0-9]+)?', value.strip()) and float(value) <= 100
                            for value in (weight, ownership))):
                raise ValueError('invalid NPS holdings row')
            # Some historical editions do not state the portfolio-weight unit.
            pct = None if header[3] == '자산군 내 비중' else float(weight)
            db.execute('INSERT INTO pension_holdings VALUES (?,?,?,?,?,?,?,?)', (
                period, published.isoformat(), available, name.strip(), int(amount), pct, float(ownership), digest,
            ))
            count += 1
        if count != expected or count == 0:
            raise ValueError('incomplete NPS holdings file')
        counts[period] = count
    return counts


def build_holdings(input_dir: Path, archive: Path) -> Path:
    """Verify a trusted release manifest and its CSVs, including on archive reuse."""
    if not input_dir.is_absolute() or input_dir.is_symlink():
        raise ValueError('expected an absolute input directory')
    manifest = _read(input_dir / 'releases.csv')
    rows = csv.reader(StringIO(manifest.decode('utf-8-sig'), newline=''), strict=True)
    if next(rows, []) != ['period_end', 'published_on', 'rows', 'sha256']:
        raise ValueError('unexpected release manifest')
    releases = {}
    for period, stamp, expected, digest in rows:
        end, published = date.fromisoformat(period), date.fromisoformat(stamp)
        if end.isoformat() != period or not period.endswith('-12-31') or published <= end or period in releases:
            raise ValueError('invalid or repeated NPS period')
        raw = _read(input_dir / f'nps_{end:%Y%m%d}.csv')
        if sha256(raw).hexdigest() != digest:
            raise ValueError('NPS release digest mismatch')
        releases[period] = (period, published, int(expected), digest, raw)
    if not releases:
        raise ValueError('empty NPS manifest')
    return build(archive, 'pension_holdings', _import, releases.values(), sha256(manifest).hexdigest())


def holdings_as_of(db: sqlite3.Connection, day: date) -> list[tuple]:
    """Return the last whole publication available as of the start of this KST day."""
    return db.execute('''SELECT period_end, reported_name, value_100m_krw, portfolio_pct, ownership_pct
        FROM pension_holdings WHERE period_end = (
            SELECT max(period_end) FROM pension_holdings WHERE available_date <= ?
        ) ORDER BY reported_name''', (day.isoformat(),)).fetchall()


if __name__ == '__main__':
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--archive', required=True, type=Path)
    parser.add_argument('--input-dir', required=True, type=Path)
    args = parser.parse_args()
    print(build_holdings(args.input_dir, args.archive))
