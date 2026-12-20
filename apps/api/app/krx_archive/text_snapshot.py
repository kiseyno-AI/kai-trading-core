"""Private point-in-time research archive of news already collected by Core.

Use available_at before selecting the newest version per (kind, id, symbol).
Unknown publication times produce NULL eligibility. Unclassified titles remain
available for independent classification. Source times are historical estimates.
observed_at is the database snapshot start. Prospective eligibility is delayed
90 seconds, with an overrun check before commit, to cover both feeds.
"""
from __future__ import annotations

import argparse
import json
import os
import sqlite3
from contextlib import closing
from datetime import datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic

from sqlalchemy import text
from sqlalchemy.engine import Connection

from app.internal.exact_repair_manifest import checkpoint_file_lock

from . import access

_RELEASE_LAG = timedelta(seconds=90)


_STOCK = """
SELECT 'stock' AS kind, e.id, s.symbol, s.market, encode(sha256(convert_to(e.url,'UTF8')),'hex') AS url_hash,
       e.title, NULL AS topic_key, NULL AS region, e.provider, e.published_at, e.collected_at,
       a.associated_at, c.classified_at, c.classifier_version, NULL AS first_seen_at, e.created_at, e.updated_at,
       CASE WHEN e.published_at IS NOT NULL THEN greatest(e.published_at, e.collected_at, a.associated_at,
            c.classified_at, e.created_at, e.updated_at) END AS source_available_at
FROM external_news_items e
CROSS JOIN LATERAL (
    SELECT symbol_id, associated_at FROM external_news_item_symbols
    WHERE external_news_item_id = e.id OFFSET 0
) a
CROSS JOIN LATERAL (SELECT symbol, market FROM symbols WHERE id = a.symbol_id OFFSET 0) s
LEFT JOIN LATERAL (
    SELECT classified_at, classifier_version FROM external_news_item_classifications
    WHERE external_news_item_id = e.id ORDER BY classified_at DESC, id DESC LIMIT 1
) c ON true
"""

_MARKET = """
SELECT 'market' AS kind, m.id, '' AS symbol, NULL AS market, m.url_hash, m.title, m.topic_key, m.region,
       m.provider, m.published_at, NULL AS collected_at, NULL AS associated_at, NULL AS classified_at,
       NULL AS classifier_version, m.first_seen_at, m.created_at, m.updated_at,
       CASE WHEN m.published_at IS NOT NULL THEN greatest(m.published_at, m.first_seen_at,
            m.created_at, m.updated_at) END AS source_available_at
FROM market_news_items m
"""

# Both sources are append-only. Revisit arrivals for a day to catch concurrent
# commits. Audit an indexed page per run for exceptional in-place corrections.
# The association table has a (symbol_id, associated_at, ...) index only. Seek
# each distinct leading key, then seek the recent tail within that symbol.
_STOCK_DELTA = """
WHERE e.id IN (
    WITH RECURSIVE linked(symbol_id) AS (
        (SELECT symbol_id FROM external_news_item_symbols ORDER BY symbol_id LIMIT 1)
        UNION ALL
        SELECT n.symbol_id FROM linked l CROSS JOIN LATERAL (
            SELECT symbol_id FROM external_news_item_symbols WHERE symbol_id > l.symbol_id
            ORDER BY symbol_id LIMIT 1
        ) n
    )
    SELECT id FROM external_news_items WHERE id > :last_stock OR collected_at >= :since
    UNION ALL
    SELECT a.external_news_item_id FROM linked l CROSS JOIN LATERAL (
        SELECT external_news_item_id FROM external_news_item_symbols
        WHERE symbol_id = l.symbol_id AND associated_at >= :since OFFSET 0
    ) a
    UNION ALL
    SELECT external_news_item_id FROM external_news_item_classifications WHERE id > :last_label - 256
    UNION ALL
    (SELECT id FROM external_news_items WHERE id > :stock_page ORDER BY id LIMIT 1024)
)
"""
_MARKET_DELTA = """
WHERE m.id IN (
    SELECT id FROM market_news_items WHERE id > :last_market OR first_seen_at >= :since
    UNION ALL
    (SELECT id FROM market_news_items WHERE id > :market_page ORDER BY id LIMIT 1024)
)
"""
_WATERMARKS = """
SELECT coalesce(max(id), 0) AS last_stock,
    (SELECT coalesce(max(id), 0) FROM market_news_items) AS last_market,
    (SELECT coalesce(max(id), 0) FROM external_news_item_classifications) AS last_label,
    coalesce((SELECT id FROM external_news_items WHERE id > :stock_page ORDER BY id OFFSET 1023 LIMIT 1), 0)
        AS stock_page,
    coalesce((SELECT id FROM market_news_items WHERE id > :market_page ORDER BY id OFFSET 1023 LIMIT 1), 0)
        AS market_page
FROM external_news_items
"""

_SCHEMA = """
CREATE TABLE IF NOT EXISTS news (
    kind TEXT, id INTEGER, symbol TEXT, market TEXT, url_hash TEXT, title TEXT, topic_key TEXT, region TEXT,
    provider TEXT, published_at TEXT, collected_at TEXT, associated_at TEXT, classified_at TEXT,
    classifier_version TEXT, first_seen_at TEXT, created_at TEXT, updated_at TEXT, source_available_at TEXT,
    observed_at TEXT NOT NULL, available_at TEXT, version INTEGER NOT NULL,
    PRIMARY KEY (kind, id, symbol, version)
) WITHOUT ROWID
"""
_CURRENT = """
CREATE VIEW IF NOT EXISTS news_current AS
SELECT n.* FROM news n WHERE NOT EXISTS (
    SELECT 1 FROM news x WHERE (x.kind, x.id, x.symbol) = (n.kind, n.id, n.symbol) AND x.version > n.version
)
"""


def _stamp(value):
    if not isinstance(value, datetime):
        return value
    if value.utcoffset() is None:
        raise ValueError('missing time zone')
    return value.astimezone(access.KST).isoformat(timespec='microseconds')


def _capture(db, source, observed, release):
    db.execute('CREATE TABLE IF NOT EXISTS checkpoint (observed_at TEXT, cursors TEXT)')
    previous = db.execute('SELECT * FROM checkpoint').fetchone()
    params = {'stock_page': 0, 'market_page': 0}
    if previous:
        if previous[0] >= observed:
            raise ValueError('archive clock did not advance')
        params = json.loads(previous[1])
        params['since'] = datetime.fromisoformat(previous[0]) - timedelta(days=1)
    counts = {}
    deadline = monotonic() + 60
    for kind, sql, delta in (('stock', _STOCK, _STOCK_DELTA), ('market', _MARKET, _MARKET_DELTA)):
        before = db.total_changes
        query = text(sql + (delta if previous else ''))
        with source.execute(query, params, execution_options={'yield_per': 2048}) as result:
            for batch in result.partitions(2048):
                if monotonic() > deadline:
                    raise TimeoutError('snapshot deadline')
                for row in batch:
                    values = tuple(map(_stamp, row))
                    last = None
                    if previous:
                        last = db.execute(
                            'SELECT * FROM news WHERE kind=? AND id=? AND symbol=? ORDER BY version DESC LIMIT 1',
                            values[:3],
                        ).fetchone()
                    if last and values == last[:-3]:
                        continue
                    known = values[-1]
                    available = max(known, release) if known else None
                    db.execute('INSERT INTO news VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)',
                               (*values, observed, available, last[-1] + 1 if last else 1))
        counts[kind] = db.total_changes - before
    marks = dict(source.execute(text(_WATERMARKS), params).mappings().one())
    if not previous:
        marks.update(stock_page=0, market_page=0)
    db.execute('DELETE FROM checkpoint')
    db.execute('INSERT INTO checkpoint VALUES (?,?)', (observed, json.dumps(marks)))
    return counts


def snapshot(output: Path, source: Connection) -> dict:
    """Atomically publish both feeds, using one bounded read-only source snapshot."""
    if not output.is_absolute() or output.resolve() != output:
        raise ValueError('expected private archive directory')
    output.mkdir(mode=0o700, exist_ok=True)
    if output.stat().st_uid != os.getuid() or output.stat().st_mode & 0o077:
        raise ValueError('expected private archive directory')
    path = output / 'news.sqlite3'
    with checkpoint_file_lock(path) as acquired:
        if not acquired:
            raise BlockingIOError('concurrent news snapshot')
        if path.exists() or path.is_symlink():
            return _write(path, source)
        # Keep the initial database invisible to readers until both feeds commit.
        with TemporaryDirectory(dir=output) as temp:
            staged = Path(temp) / path.name
            staged.touch(mode=0o600)
            result = _write(staged, source)
            os.link(staged, path)
            return result


def _write(path: Path, source: Connection) -> dict:
    info = path.lstat()
    if (path.is_symlink() or not path.is_file() or info.st_uid != os.getuid()
            or info.st_mode & 0o077 or info.st_nlink != 1):
        raise ValueError('expected private archive file')
    with closing(sqlite3.connect(path, timeout=0)) as db, db:
        db.execute('PRAGMA trusted_schema=OFF')
        db.execute('BEGIN IMMEDIATE')
        objects = set(db.execute(
            "SELECT name, type FROM sqlite_schema WHERE type <> 'index' AND name NOT LIKE 'sqlite_%'"
        ))
        if objects and objects != {('news', 'table'), ('checkpoint', 'table'), ('news_current', 'view')}:
            raise ValueError('unexpected archive schema')
        db.execute(_SCHEMA)
        db.execute(_CURRENT)
        db.execute('CREATE INDEX IF NOT EXISTS news_available ON news(kind, available_at)')
        db.execute('CREATE INDEX IF NOT EXISTS news_published ON news(kind, published_at)')
        with source.begin():
            source.exec_driver_sql('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY')
            source.exec_driver_sql("SET LOCAL statement_timeout='15s'")
            source.exec_driver_sql("SET LOCAL lock_timeout='500ms'")
            source.exec_driver_sql("SET LOCAL idle_in_transaction_session_timeout='15s'")
            source.exec_driver_sql("SET LOCAL timezone='Asia/Seoul'")
            if source.exec_driver_sql('SHOW transaction_read_only').scalar_one() != 'on':
                raise ValueError('source is writable')
            observed = source.exec_driver_sql('SELECT transaction_timestamp()').scalar_one()
            # All new rows get a conservative bound in one pass. Abort the batch
            # if either clock reaches the bound before both feeds are ready.
            start = access.now()
            deadline = monotonic() + _RELEASE_LAG.total_seconds()
            release = max(start, observed) + _RELEASE_LAG
            counts = _capture(db, source, _stamp(observed), _stamp(release))
        finished = access.now()
        if not start <= finished < release or monotonic() >= deadline:
            raise TimeoutError('archive availability bound exceeded')
        return counts


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    try:
        from app.db import isolated_engine

        with isolated_engine.connect() as source:
            result = snapshot(args.output, source)
    except Exception as exc:  # noqa: BLE001 - keep credentials and provider data out of scheduler logs
        print(json.dumps({'status': 'failed', 'error': type(exc).__name__}))
        return 1
    print(json.dumps({'status': 'completed', 'added': result}))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
