"""Validate sealed public KRX research files without adjusting or joining price histories."""

from __future__ import annotations

import argparse
import json
import os
import sqlite3
from collections import defaultdict
from datetime import date, timedelta
from hashlib import sha256
from io import BytesIO
from pathlib import Path
from typing import TypedDict

import numpy as np
import pandas as pd

from app.market.symbol_codes import is_canonical_krx_short_code

from .history import build, read_archive
from .sessions import FIRST_DAY, trading_days

_INDICES = {'year_ks11': 'KOSPI', 'year_kq11': 'KOSDAQ'}
_DEFAULT_STOCK_YEAR = 2014
_EXTENSION_END = '2014-01-10'
_NUMBERS = ['Open', 'High', 'Low', 'Close', 'Volume', 'Amount']


def _read(path, digest):
    if path.is_symlink() or not path.is_file():
        raise ValueError('missing or indirect source')
    data = path.read_bytes()
    if sha256(data).hexdigest() != digest:
        raise ValueError('source digest mismatch')
    return data


def _rows(raw, year, market, expected):
    stock = market is None
    numeric = _NUMBERS + (['Stocks', 'Marcap'] if stock else [])
    columns = ['Date', *numeric] + (['Market', 'MarketId', 'Code', 'Name'] if stock else [])
    batches = pd.read_csv(BytesIO(raw), usecols=columns, compression='gzip' if stock else None,
                          chunksize=60_000, dtype={'Code': str, 'Date': str}, keep_default_na=False)
    for data in batches:
        if stock:
            ids = data['Market'].map({'KOSPI': 'STK', 'KOSDAQ': 'KSQ', 'KONEX': 'KNX'})
            valid = all(code == code.strip() and is_canonical_krx_short_code(code)
                        for code in data['Code'].unique())
            if not ids.eq(data['MarketId']).all() or not valid:
                raise ValueError('market or symbol mismatch')
            data = data.loc[data['Market'] != 'KONEX'].copy()
        else:
            data['Code'] = data['Market'] = market
            data['Name'] = data['Stocks'] = data['Marcap'] = None
        for day in data['Date'].unique():
            parsed = date.fromisoformat(day)
            if parsed.year != year or day != parsed.isoformat():
                raise ValueError('source year mismatch')
        numbers = data[numeric].to_numpy(dtype=float)
        if not np.isfinite(numbers).all() or (numbers < 0).any():
            raise ValueError('invalid price or quantity')
        integer_fields = numeric if stock else ['Volume', 'Amount']
        for field in integer_fields:
            values = pd.to_numeric(data[field])
            if (values >= 2**53).any() or (values % 1 != 0).any():
                raise ValueError('invalid integral observation')
            data[field] = values.astype('int64')
        data['usable'] = (data['Date'].isin(expected) & data[_NUMBERS].gt(0).all(axis=1)
                          & data['High'].ge(data[['Open', 'Close']].max(axis=1))
                          & data['Low'].le(data[['Open', 'Close']].min(axis=1))).astype(int)
        data['series'] = 'stock' if stock else 'index'
        fields = ['Date', 'series', 'Market', 'Code', 'Name', *_NUMBERS, 'Stocks', 'Marcap', 'usable']
        yield from data[fields].itertuples(index=False, name=None)


def _coverage(rows, expected):
    actual = {day for day, _, _ in rows}
    valid = {day for day, _, n in rows if n}
    return {'expected_days': len(expected), 'observed_days': len(actual & expected),
                'usable_days': len(valid), 'rows': sum(n for _, n, _ in rows),
                'usable_rows': sum(n for _, _, n in rows), 'missing': sorted(expected - actual),
                'unexpected': sorted(actual - expected), 'no_usable_prices': sorted((actual & expected) - valid)}


def _import(db, inputs):
    sources, through, stock_through_year = inputs
    db.execute('''CREATE TABLE prices(
        day TEXT,series TEXT,market TEXT,symbol TEXT,name TEXT,
        open NUMERIC,high NUMERIC,low NUMERIC,close NUMERIC,volume INTEGER,
        turnover INTEGER,shares INTEGER,market_cap INTEGER,usable INTEGER,
        PRIMARY KEY(day,series,market,symbol)) WITHOUT ROWID''')
    calendar = {str(d) for d in trading_days(FIRST_DAY, through)}
    for path, year, market, digest in sources:
        db.executemany('INSERT INTO prices VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)',
                       _rows(_read(path, digest), year, market, calendar))
    counts = defaultdict(list)
    for day, kind, market, n, ok in db.execute('''
        SELECT day,series,market,count(*),sum(usable) FROM prices GROUP BY day,series,market
    '''):
        counts[f'{kind}/{market}'].append((day, n, ok))
    summary = {'extension': {}, 'full': {}}
    for kind in ('stock', 'index'):
        end = min(through, date(stock_through_year, 12, 31)) if kind == 'stock' else through
        expected = {d for d in calendar if d <= str(end)}
        for market in _INDICES.values():
            key = f'{kind}/{market}'
            rows = counts[key]
            summary['full'][key] = _coverage(rows, expected)
            summary['extension'][key] = _coverage(
                [r for r in rows if r[0] <= _EXTENSION_END],
                {d for d in expected if d <= _EXTENSION_END},
            )
    return summary


def archive(stocks: Path, indices: Path, manifest: Path, output: Path, through: date,
            *, stock_through_year=_DEFAULT_STOCK_YEAR):
    if not FIRST_DAY.year <= stock_through_year <= max(_DEFAULT_STOCK_YEAR, through.year):
        raise ValueError('invalid stock coverage')
    digests = {}
    for line in manifest.read_text().splitlines():
        digest, label = line.split()
        if label in digests:
            raise ValueError('duplicate manifest entry')
        digests[label] = digest
    sources: dict[str, tuple[Path, int, str | None]] = {}
    for year in range(FIRST_DAY.year, through.year + 1):
        if year <= stock_through_year:
            name = f'marcap-{year}.csv.gz'
            sources[name] = (stocks / name, year, None)
        for folder, market in _INDICES.items():
            name = f'{folder}/{year}.csv'
            sources[name] = (indices / name, year, market)
    if sources.keys() != digests.keys():
        raise ValueError('expected one source per year and series')
    for label, (path, _, _) in sources.items():
        _read(path, digests[label])
    fingerprint = sha256(json.dumps([str(through), digests], sort_keys=True).encode()).hexdigest()
    args = ([(*info, digests[label]) for label, info in sources.items()], through, stock_through_year)
    path = build(output, 'historical_prices', _import, args, fingerprint)
    with read_archive(path) as db:
        summary = json.loads(db.execute('SELECT counts FROM archive_metadata').fetchone()[0])
    return path, summary


class _IndexCoverage(TypedDict):
    matched: int
    different: list[list]
    missing: list[str]


def compare(path: Path, peers: Path, *, year=2014):
    """Audit overlapping observations by code and market only. Never infer fungibility."""
    index = {m: _IndexCoverage(matched=0, different=[], missing=[]) for m in _INDICES.values()}
    with read_archive(path) as db, read_archive(peers / 'index_closes.sqlite3') as kis:
        for market, day, reference in kis.execute(
            'SELECT market,day,close FROM index_closes ORDER BY market,day'
        ):
            row = db.execute("""
                SELECT close FROM prices WHERE day=? AND series='index' AND market=? AND usable=1
            """, (day, market)).fetchone()
            if not row:
                index[market]['missing'].append(day)
            elif row[0] != reference:
                index[market]['different'].append([day, reference, row[0]])
            else:
                index[market]['matched'] += 1

        bars = peers / 'bars.sqlite3'
        if bars.is_symlink() or not bars.is_file():
            raise ValueError('missing sealed bars')
        db.execute('ATTACH DATABASE ? AS peer', (bars.absolute().as_uri() + '?mode=ro&immutable=1',))
        db.row_factory = sqlite3.Row
        stocks = db.execute('''
            WITH instruments AS (
                SELECT symbol, min(market) AS market FROM peer.instruments
                GROUP BY symbol HAVING count(*)=1
            ), overlaps AS (
                SELECT p.symbol, b.usable, p.close=b.close AS closing,
                    p.volume=b.volume AS vol,
                    (p.open,p.high,p.low,p.close)=(b.open,b.high,b.low,b.close) AS ohlc
                FROM prices p
                LEFT JOIN instruments i ON i.symbol=p.symbol AND i.market=p.market
                LEFT JOIN peer.bars b ON b.symbol=i.symbol AND b.day=p.day
                WHERE p.series='stock' AND p.usable=1 AND p.day BETWEEN ? AND ?
            )
            SELECT count(*) AS public_usable,
                   count(*) FILTER (WHERE usable=1) AS comparable,
                   count(DISTINCT symbol) FILTER (WHERE usable=1) AS comparable_codes,
                   count(*) FILTER (WHERE usable=1 AND ohlc) AS same_ohlc,
                   count(*) FILTER (WHERE usable=1 AND ohlc AND vol) AS same_ohlcv,
                   count(*) FILTER (WHERE usable=1 AND NOT closing) AS different_close
            FROM overlaps
        ''', (f'{year}-01-01', f'{year}-12-31')).fetchone()
    return {'index': index, 'stock': dict(stocks), 'year': year}


def kind_coverage(path: Path, actions: Path, start: date, end: date):
    """Count prior observations for later delisting events. Never infer payout or identity."""
    by_code = defaultdict(list)
    with read_archive(actions) as events:
        for event_id, symbol, issuer, day in events.execute('''
            SELECT a.event_id, a.symbol, k.issuer, a.effective_date
            FROM actions a LEFT JOIN kind_details k ON k.event_id=a.event_id
            WHERE a.source='KIND' AND a.event='delisting' AND a.effective_date BETWEEN ? AND ?
        ''', (str(start), str(end))):
            lower = str(date.fromisoformat(day) - timedelta(days=365))
            by_code[symbol].append((event_id, issuer, lower, day))
    codes, exact = set(), set()
    exact_rows = 0
    # Read each eligible price once. The KIND export is a local retrospective
    # label and never a historical input or authority to rewrite a symbol.
    with read_archive(path) as db:
        if by_code:
            slots = ','.join('?' for _ in by_code)
            for day, symbol, name in db.execute(f'''
                SELECT day, symbol, name FROM prices
                WHERE day>=? AND day<? AND series='stock' AND usable=1 AND symbol IN ({slots})
            ''', (str(start - timedelta(days=365)), str(end), *by_code)):
                for event_id, issuer, lower, event_day in by_code[symbol]:
                    if lower <= day < event_day:
                        codes.add(event_id)
                        if name and issuer == name:
                            exact.add(event_id)
                            exact_rows += 1
    total = sum(map(len, by_code.values()))
    return {'events': total, 'name_and_code': len(exact), 'code_only': len(codes - exact),
                'unobserved': total - len(codes), 'matched_event_rows': exact_rows}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    for option in ('stocks', 'indices', 'manifest', 'output', 'peers'):
        parser.add_argument(f'--{option}', type=Path, required=True)
    parser.add_argument('--through', type=date.fromisoformat, required=True)
    parser.add_argument('--stock-through-year', type=int, default=_DEFAULT_STOCK_YEAR)
    parser.add_argument('--kind', type=Path)
    args = parser.parse_args(argv)
    path, coverage = archive(args.stocks, args.indices, args.manifest, args.output, args.through,
                             stock_through_year=args.stock_through_year)
    report = {'coverage': coverage, 'overlap': compare(path, args.peers),
                  'through': str(args.through), 'stock_through_year': args.stock_through_year}
    if args.kind:
        end = min(date(args.stock_through_year, 12, 31), args.through)
        report['kind'] = kind_coverage(path, args.kind, FIRST_DAY, end)
        if end.year > 2014:
            report['kind_since_2015'] = kind_coverage(path, args.kind, date(2015, 1, 1), end)
    print(json.dumps(report, sort_keys=True))


if __name__ == '__main__':
    os.umask(0o077)
    os.nice(15)
    main()
