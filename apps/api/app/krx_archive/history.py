"""Build isolated research snapshots from a local, immutable PostgreSQL backup."""

from __future__ import annotations

import argparse
from collections import Counter
from contextlib import closing
from datetime import date
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import sqlite3
import subprocess
from time import monotonic, sleep

_TABLES = {
    'symbols', 'daily_price_bars', 'daily_pykrx_enrichment_rows', 'daily_market_risk_snapshots',
    'dart_disclosure_events', 'dart_fundamentals_snapshots', 'dart_fundamentals_highlights',
    'eod_collection_runs',
    'broker_orders', 'broker_order_events', 'execution_fills',
}
_ESCAPES = dict(zip('bfnrtv\\', '\b\f\n\r\t\v\\'))


def _decode(value):
    if value == r'\N':
        return None
    if '\\' not in value:
        return value
    return re.sub(r'\\([bfnrtv\\])', lambda m: _ESCAPES[m[1]], value)


def parse_copy(table, lines):
    """Decode pg_restore COPY text as values. Never run SQL from the dump."""
    if table not in _TABLES:
        raise ValueError('unexpected archive table')
    columns = None
    for line in lines:
        if columns is None:
            match = re.fullmatch(r'COPY public\.([a-z_]+) \(([a-z_, 0-9]+)\) FROM stdin;\n?', line)
            if match and match[1] == table:
                columns = match[2].split(', ')
            continue
        if line.rstrip('\n') == r'\.':
            return
        fields = line.rstrip('\n').split('\t')
        if len(columns) != len(fields):
            raise ValueError('invalid COPY row width')
        yield dict(zip(columns, map(_decode, fields)))
    raise ValueError(f'incomplete or missing COPY data for {table}')


def dump_rows(dump, table):
    if table not in _TABLES:
        raise ValueError('unexpected archive table')
    # No connection parameters, database driver, live .env, or SQL interpreter.
    with subprocess.Popen(
        ['pg_restore', '--data-only', '--no-owner', '--no-privileges', '-t', table,
         '-f', '-', str(dump.resolve())], stdout=subprocess.PIPE,
        encoding='utf-8', env={'PATH': os.environ['PATH'], 'LC_ALL': 'C'},
    ) as proc:
        assert proc.stdout is not None
        try:
            start = monotonic()
            for count, row in enumerate(parse_copy(table, proc.stdout), 1):
                if count % 10000 == 0:
                    # Bound even cached backup scans to 30k rows per second.
                    sleep(max(0.0, 1 / 3 - (monotonic() - start)))
                    start = monotonic()
                yield row
            for _ in proc.stdout:
                pass
            if proc.wait():
                raise ValueError('backup read failed')
        finally:
            if proc.poll() is None:
                proc.terminate()


def import_instruments(db, rows):
    db.execute('''CREATE TABLE instruments(
        symbol_id INTEGER PRIMARY KEY, symbol TEXT, market TEXT, isin TEXT, name TEXT, kind TEXT)''')
    db.executemany('INSERT INTO instruments VALUES(?,?,?,?,?,?)', (
        (s['id'], s['symbol'], s['market'], s.get('standard_code'), s.get('name_ko'), s.get('instrument_type'))
        for s in rows('symbols') if s['market'] in ('KOSPI', 'KOSDAQ', 'KONEX', 'KRX')
    ))
    symbols = dict(db.execute('SELECT symbol_id, symbol FROM instruments'))
    if not symbols:
        raise ValueError('no domestic instruments')
    return symbols


# For this session the independent KRX comparison disagreed on 2,407 positive
# stored closes. Preserve it for audit but exclude it from the research sample.
_QUARANTINED_DAYS = {'2026-07-23'}


def import_bars(db, rows):
    symbols = import_instruments(db, rows)
    db.execute('''CREATE TABLE bars(
        symbol TEXT NOT NULL, day TEXT NOT NULL, open INTEGER, high INTEGER, low INTEGER, close INTEGER,
        volume INTEGER, turnover INTEGER, source TEXT, captured_at TEXT, usable INTEGER NOT NULL,
        PRIMARY KEY(symbol, day)) WITHOUT ROWID''')
    counts = Counter(instruments=len(symbols))

    def records():
        for r in rows('daily_price_bars'):
            symbol = symbols.get(int(r['symbol_id']))
            if symbol is None:
                continue
            day = date.fromisoformat(r['trade_date']).isoformat()
            o, h, lo, c, v, amount = (int(r[k]) if r[k] is not None else None for k in (
                'open_price', 'high_price', 'low_price', 'close_price', 'volume', 'turnover'))
            usable = (all(x is not None and x > 0 for x in (o, h, lo, c, v))
                      and lo <= min(o, c) <= max(o, c) <= h and day not in _QUARANTINED_DAYS)
            counts['usable' if usable else 'quarantined'] += 1
            yield (symbol, day, o, h, lo, c, v, amount if amount and amount > 0 else None,
                   r['source'], r['captured_at'], usable)

    db.executemany('INSERT INTO bars VALUES(?,?,?,?,?,?,?,?,?,?,?)', records())
    if not counts['usable']:
        raise ValueError('no valid price rows')
    return dict(counts)


def read_archive(path: Path):
    if path.is_symlink() or not path.is_file():
        raise FileNotFoundError(path)
    db = sqlite3.connect(path.absolute().as_uri() + '?mode=ro&immutable=1', uri=True)
    db.execute('PRAGMA query_only=ON')
    db.execute('PRAGMA trusted_schema=OFF')
    return closing(db)


def build(root, name, importer, rows, snapshot):
    """A completed stage is immutable. Keep a failed stage out of readers' paths."""
    if not re.fullmatch('[a-z_]+', name) or not root.is_absolute() or not root.is_dir() or root.is_symlink():
        raise ValueError('expected an existing absolute archive directory and stage name')
    path = root / f'{name}.sqlite3'
    with (root / '.writer.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if path.is_symlink():
            raise ValueError('refusing a symlink')
        if path.exists():
            with closing(sqlite3.connect(path.as_uri() + '?mode=ro', uri=True)) as db:
                if db.execute('SELECT snapshot FROM archive_metadata').fetchone() != (snapshot,):
                    raise ValueError('source changed, use a new research directory')
            return path
        if shutil.disk_usage(root).free < 4 * 1024**3:
            raise OSError('research disk reserve reached')
        partial = root / f'.{name}.{os.getpid()}.part'
        partial.touch(mode=0o600, exist_ok=False)
        try:
            with closing(sqlite3.connect(partial)) as db:
                db.execute('PRAGMA cache_size=-32768')
                db.execute('PRAGMA temp_store=FILE')
                db.execute('BEGIN')
                counts = importer(db, rows)
                db.execute('CREATE TABLE archive_metadata(snapshot TEXT, counts TEXT)')
                db.execute('INSERT INTO archive_metadata VALUES(?,?)', (snapshot, json.dumps(counts)))
                db.commit()
                if db.execute('PRAGMA quick_check').fetchone() != ('ok',):
                    raise ValueError('archive integrity check failed')
            os.link(partial, path)
        finally:
            partial.unlink(missing_ok=True)
    return path


def _input_hash(root, stage):
    if not root.is_absolute() or root.is_symlink() or not root.is_dir():
        raise ValueError('expected an absolute input directory')
    pattern = {'openapi': 'krx-openapi/*/*.json', 'index_closes': '*/*-index.json',
               'supplements': '*.csv'}[stage]
    digest = hashlib.sha256()
    if stage == 'openapi':
        from . import access
        approval = access.approval()
        approval.require(access.now().date())
    for path in sorted(root.glob(pattern)):
        if stage == 'openapi':
            approval.require(access.now().date(), path.stem)
        if stage == 'index_closes' and path.name not in ('KOSPI-index.json', 'KOSDAQ-index.json'):
            continue
        if any(p.is_symlink() for p in (path, path.parent, path.parent.parent)) or not path.is_file():
            raise ValueError('unexpected input path')
        if path.stat().st_size > 64 * 1024**2:
            raise ValueError('oversized source')
        with path.open('rb') as stream:
            digest.update(str(path.relative_to(root)).encode() + b'\0')
            digest.update(hashlib.file_digest(stream, 'sha256').digest())
    return digest.hexdigest()


def _import_dump(args, parser):
    from .filings import import_filings, require_verified_schema
    from .flow import import_flow
    from .risk import import_risk
    from .membership import import_membership

    dump = args.dump.resolve(strict=True)
    before = dump.stat()
    if not dump.is_file():
        parser.error('expected a regular backup file')
    with dump.open('rb') as stream:
        if stream.read(5) != b'PGDMP':
            parser.error('expected a PostgreSQL custom-format backup')
    snapshot = f'{dump.name}/{before.st_size}/{before.st_mtime_ns}'

    def importer(db, source):
        if args.stage in ('risk', 'flow'):
            import_instruments(db, source)
        result = {'bars': import_bars, 'risk': import_risk, 'flow': import_flow,
                  'filings': import_filings, 'membership': import_membership}[args.stage](db, source)
        after = dump.stat()
        if (after.st_ino, after.st_mtime_ns, after.st_size) != (before.st_ino, before.st_mtime_ns, before.st_size):
            raise ValueError('backup changed during export')
        if not any(n for k, n in result.items() if k not in ('skipped', 'undated_balances', 'conflicting_days')):
            raise ValueError('no supported rows')
        return result

    path = build(args.archive, args.stage, importer, lambda table: dump_rows(dump, table), snapshot)
    if args.stage == 'filings':
        with read_archive(path) as db:
            require_verified_schema(db)
    return path


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--archive', required=True, type=Path)
    inputs = parser.add_mutually_exclusive_group(required=True)
    inputs.add_argument('--dump', type=Path)
    inputs.add_argument('--input-dir', type=Path)
    parser.add_argument('stage', choices=['bars', 'risk', 'flow', 'filings', 'membership',
                                         'supplements', 'openapi', 'index_closes'])
    args = parser.parse_args(argv)
    if (args.stage in ('supplements', 'openapi', 'index_closes')) != bool(args.input_dir):
        parser.error('supplements, index_closes and openapi require --input-dir, all other stages require --dump')
    if args.input_dir:
        from .openapi_import import import_openapi
        from .index_closes import import_index_closes
        from .supplements import import_supplements
        snapshot = _input_hash(args.input_dir, args.stage)

        def importer(db, root):
            result = {'openapi': import_openapi, 'index_closes': import_index_closes,
                      'supplements': import_supplements}[args.stage](db, root)
            if snapshot != _input_hash(root, args.stage):
                raise ValueError('source changed during import')
            return result

        path = build(args.archive, args.stage, importer, args.input_dir, snapshot)
    else:
        path = _import_dump(args, parser)
    with closing(sqlite3.connect(path.as_uri() + '?mode=ro', uri=True)) as db:
        print(args.stage, db.execute('SELECT counts FROM archive_metadata').fetchone()[0])


if __name__ == '__main__':
    os.umask(0o077)
    os.nice(15)
    main()
