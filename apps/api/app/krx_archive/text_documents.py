"""Observation-only references to private licensed text and verified DART receipts."""
from __future__ import annotations

import json
import os
import re
import sqlite3
import stat
from contextlib import closing
from datetime import date, datetime, timedelta
from hashlib import sha256
from pathlib import Path

from app.internal.exact_repair_manifest import write_checkpoint

from . import access
from .filing_documents import material_events


def _read(path: Path, limit: int) -> bytes:
    if path.resolve() != path.absolute():
        raise ValueError('unexpected archive link')
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), 'rb') as handle:
        info = os.fstat(handle.fileno())
        if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid()
                or info.st_mode & 0o077 or info.st_size > limit):
            raise ValueError('expected a bounded private file')
        data = handle.read(limit + 1)
        if len(data) != info.st_size:
            raise ValueError('archive changed during read')
        return data


def _stamp(value: str) -> datetime:
    stamp = datetime.fromisoformat(value)
    if stamp.utcoffset() is None:
        raise ValueError('missing source zone')
    return stamp.astimezone(access.KST)


def _article(db: sqlite3.Connection, row: dict, now: datetime) -> dict:
    if not isinstance(row, dict) or row.get('licensed') is not True:
        raise ValueError('unlicensed input')
    article = row['article_id']
    source, url_hash, body = row['source'], row['url_hash'], row['body']
    released = _stamp(row['released_at'])
    if (type(article) is not int or not 0 < article < 2**63
            or not re.fullmatch(r'[a-zA-Z0-9_.-]{1,60}', source)
            or not re.fullmatch('[0-9a-f]{64}', url_hash)
            or not isinstance(body, str) or not 80 <= len(body.strip()) <= 100_000 or released > now):
        raise ValueError('invalid licensed article')
    # Bind to an already observed article. Never accept symbol assignments from the feed.
    match = db.execute("""SELECT title, published_at, available_at FROM news_current
        WHERE kind='stock' AND id=? AND url_hash=? AND available_at IS NOT NULL
        ORDER BY available_at LIMIT 1""", (article, url_hash)).fetchone()
    if not match or _stamp(match[1]) > now or _stamp(match[2]) > now or body.strip() == match[0]:
        raise ValueError('unmatched article')
    return dict(article_id=article, url_hash=url_hash, source=source, released_at=released.isoformat(),
                sha256=sha256(body.encode()).hexdigest(), body=body)


def capture_bodies(root: Path, day: date) -> dict:
    """One bounded, immutable batch per local capture. No URL fetching."""
    source = root / 'incoming' / f'{day}.jsonl'
    target = root / 'capture' / f'{day}.licensed.json'
    if target.exists():
        return json.loads(_read(target, 16 << 20))['result']
    if not source.exists():
        return {'status': 'not_configured'}
    rows = _read(source, 4 << 20).splitlines()
    if len(rows) > 1000:
        raise ValueError('too many articles')
    now = access.now()
    if now.date() != day:
        raise ValueError('out of session')
    path = root / 'capture' / 'news.sqlite3'
    if path.is_symlink():
        raise ValueError('unexpected archive link')
    rejected = 0
    articles: dict[int, dict] = {}
    conflicts: set[int] = set()
    with closing(sqlite3.connect(path.as_uri() + '?mode=ro', uri=True, timeout=1)) as db:
        db.execute('PRAGMA trusted_schema=OFF')
        db.execute('BEGIN')
        for line in rows:
            try:
                item = _article(db, json.loads(line), now)
            except (KeyError, TypeError, ValueError, OverflowError):
                rejected += 1
                continue
            key = item['article_id']
            if articles.setdefault(key, item) != item:
                conflicts.add(key)
    for key in conflicts:
        del articles[key]
        rejected += 1
    result = dict(status='partial' if rejected else 'completed', stored=len(articles), rejected=rejected)
    write_checkpoint(target, dict(observed_at=access.now().isoformat(), result=result, articles=list(articles.values())))
    return result


def read_filing(folder: Path, day: date) -> tuple[dict, dict]:
    """Return the verified reference and its exact private document from the same read."""
    receipt = json.loads(_read(folder / 'receipt.json', 65536))
    raw = _read(folder / 'document.json', 8 << 20)
    doc = json.loads(raw)
    event, = material_events([doc], day, set())
    digest = sha256(raw).hexdigest()
    if (folder.name != 'material-' + event['receipt_no'] or receipt['session'] != day.isoformat()
            or receipt['document_sha256'] != digest or receipt['sha256'] != doc['sha256']
            or not re.fullmatch('[0-9a-f]{64}', doc['sha256'])
            or not isinstance(doc['text'], str) or not doc['text'].strip()):
        raise ValueError('invalid filing receipt')
    # DART displays minutes, so the first safe instant is the next minute.
    known = max(_stamp(receipt['observed_at']), _stamp(event['displayed_minute_kst']) + timedelta(minutes=1))
    return {'receipt_no': event['receipt_no'], 'corp_code': event['corp_code'], 'correction': event['correction'],
                'kind': event['kind'], 'sha256': digest, 'known_at': known.isoformat()}, doc


def document_index(root: Path, cutoff: datetime) -> dict:
    """Expose identifiers only. Keep amendments and supersede duplicate article deliveries."""
    news: dict[int, dict] = {}
    filings = []
    invalid = 0
    for offset in reversed(range(14)):
        day = cutoff.date() - timedelta(days=offset)
        batch = root / 'capture' / f'{day}.licensed.json'
        if batch.exists():
            try:
                feed = json.loads(_read(batch, 16 << 20))
                known = _stamp(feed['observed_at'])
                for row in feed['articles']:
                    if not _stamp(row['released_at']) <= known < cutoff:
                        continue
                    if sha256(row['body'].encode()).hexdigest() != row['sha256']:
                        raise ValueError('article digest mismatch')
                    key = row['article_id']
                    if news.get(key, {}).get('sha256') != row['sha256']:
                        news[key] = dict(article_id=key, url_hash=row['url_hash'], sha256=row['sha256'],
                                         batch=str(day), known_at=known.isoformat())
            except (OSError, ValueError, KeyError, TypeError, OverflowError):
                invalid += 1
        for folder in sorted((root.parent / 'daily' / str(day)).glob('material-*')):
            try:
                record, _ = read_filing(folder, day)
                if _stamp(record['known_at']) < cutoff:
                    filings.append(record)
            except (OSError, ValueError, KeyError, TypeError, OverflowError):
                invalid += 1
    return {'news': list(news.values()), 'filings': filings, 'invalid': invalid}
