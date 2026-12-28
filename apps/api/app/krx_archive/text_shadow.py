"""Observation-only context for paper replays. Never invoked by a live decider."""
from __future__ import annotations

import argparse
import json
import os
import re
import sqlite3
import unicodedata
from contextlib import closing
from datetime import date, datetime, time, timedelta
from pathlib import Path

from app.internal.exact_repair_manifest import checkpoint_file_lock, write_checkpoint

from . import access
from .openapi import idle_snapshot
from .sessions import trading_days
from .text_documents import capture_bodies, document_index
from .text_events import normalize_title
from .text_global import read_gpr, refresh_gpr
from .text_industry import industry_features
from .text_panel import KST, Observation, daily_events


def mentions(name, title):
    short = normalize_title(name)
    if len(short) < 2:
        return False
    if len(short) == 2:
        words = unicodedata.normalize('NFKC', title).casefold()
        return bool(re.search(r'(?<![가-힣a-z0-9])' + re.escape(short) + r'(?![가-힣a-z0-9])', words))
    return short in normalize_title(title)


def research_packet(day, at, stock, market, gpr, names):
    if at.utcoffset() is None:
        raise ValueError('missing cutoff zone')
    cutoff = min(datetime.combine(day, time(8), KST), at.astimezone(KST))
    sessions = trading_days(day - timedelta(days=30), day)[-5:]
    if not sessions or day != sessions[-1]:
        raise ValueError('not a trading day')
    observations = []
    for row in stock:
        if not mentions(names.get(row['symbol'], ''), row['title']):
            continue
        known = datetime.fromisoformat(row['available_at'])
        published = datetime.fromisoformat(row['published_at'])
        if published <= known < cutoff and known - published <= timedelta(hours=48):
            observations.append(Observation(row['symbol'], row['title'], known, row['url_hash']))
    events = daily_events(observations, sessions)
    roles = {}
    for role, window in (('short-term-decider', 1), ('signal-decider', 5)):
        by_code = {}
        for d in sessions[-window:]:
            for code, event in events[d].items():
                evidence = by_code.setdefault(code, {'events': [], 'last_day': None})
                evidence['events'] = sorted(set(evidence['events']) | event.kinds)
                evidence['last_day'] = d.isoformat()
        roles[role] = by_code
    eligible = (dict(r) for r in market if datetime.fromisoformat(r['available_at']) < cutoff)
    context = industry_features(eligible, [day])[day]
    release = None
    if gpr and datetime.fromisoformat(gpr['observed_at']) < cutoff:
        last = gpr['rows'][-1]
        if timedelta() <= day - date.fromisoformat(last['day']) <= timedelta(days=21):
            release = {**last, 'observed_at': gpr['observed_at']}
    # Validation has not established any transferable predictive coefficient.
    # The output contract contains observations only and has no promotion toggle.
    return {'mode': 'paper_only', 'session': day.isoformat(), 'cutoff': cutoff.isoformat(),
                'roles': roles, 'market': context, 'gpr': release, 'signals': [],
                'validation': 'insufficient_forward_evidence'}


def export_packet(root, session, now):
    path = root / 'capture' / 'news.sqlite3'
    if path.is_symlink() or not path.is_file():
        raise ValueError('missing news archive')
    names = json.loads((root / 'names.json').read_text(encoding='utf-8'))
    if names['day'] >= session.isoformat():
        raise ValueError('future name map')
    cutoff = min(datetime.combine(session, time(8), KST), now.astimezone(KST))
    # Match the archive's fixed KST offset and microsecond width for SQL text comparisons.
    stamp = cutoff.isoformat(timespec='microseconds')
    with closing(sqlite3.connect(path.as_uri() + '?mode=ro', uri=True, timeout=1)) as db:
        db.row_factory = sqlite3.Row
        db.execute('PRAGMA trusted_schema=OFF')
        db.execute('BEGIN')
        # Resolve the version eligible then. A later correction cannot displace it.
        # SQLite unary + disqualifies the time-only index for the correlated
        # probe. Use one article primary-key seek instead of scanning the feed.
        def rows(kind, days):
            start = (cutoff - timedelta(days=days)).isoformat(timespec='microseconds')
            return db.execute("""
                SELECT id, symbol, title, url_hash, published_at, available_at, first_seen_at FROM news n
                WHERE kind=? AND published_at>=? AND available_at<?
                AND NOT EXISTS (SELECT 1 FROM news newer
                    WHERE newer.kind=n.kind AND newer.id=n.id AND newer.symbol=n.symbol
                    AND newer.version>n.version AND +newer.available_at<?)
            """, (kind, start, stamp, stamp))

        packet = research_packet(session, cutoff, rows('stock', 35), rows('market', 35),
                                 read_gpr(root / 'gpr', before=cutoff), names['symbols'])
    packet['name_date'] = names['day']
    packet['documents'] = document_index(root, cutoff)
    return packet


def run(root: Path, live: Path, *, online=False):
    now = access.now()
    if not (root.is_absolute() and root.resolve() == root and root.is_dir()
            and root.stat().st_uid == os.getuid() and not root.stat().st_mode & 0o077):
        raise ValueError('private research directory required')
    # One independent pre-market capture. Skip entirely during daily work.
    stamp = now.date().isoformat()
    receipt = root / f'{stamp}.capture.json'
    output = root / f'{stamp}.paper.json'
    # A capture just before 06:00 can still publish from disk, never resume DB work.
    if not time(3) <= now.time() < time(6, 30) or (now.hour >= 6 and not receipt.is_file()):
        return 'outside_window'
    with checkpoint_file_lock(output) as acquired:
        if not acquired or output.exists():
            return 'unchanged'
        if not idle_snapshot(live):
            return 'busy'
        if not receipt.exists():
            from app.db import isolated_engine

            from .text_snapshot import snapshot

            with isolated_engine.connect() as source:
                counts = snapshot(root / 'capture', source)
            provider = 'local'
            if online and idle_snapshot(live):
                try:
                    refresh_gpr(root / 'gpr', online=True)
                    provider = 'checked'
                except Exception as exc:  # noqa: BLE001 - keep credentials and provider data out of scheduler logs
                    provider = type(exc).__name__
            try:
                bodies = capture_bodies(root, now.date())
            except Exception as exc:  # Optional licensed delivery must not suppress headline evidence.
                bodies = {'status': 'failed', 'error': type(exc).__name__}
            write_checkpoint(receipt, {'added': counts, 'provider': provider, 'licensed': bodies,
                                       'finished': access.now().isoformat()})
            return 'captured'
        completed = datetime.fromisoformat(json.loads(receipt.read_text())['finished'])
        if now - completed < timedelta(seconds=90):
            return 'pending_release'
        if not trading_days(now.date(), now.date()):
            return 'closed'
        packet = export_packet(root, now.date(), now)
        write_checkpoint(output, packet)
        return 'published'


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--root', type=Path, required=True)
    parser.add_argument('--live', type=Path, required=True)
    parser.add_argument('--online-gpr', action='store_true')
    args = parser.parse_args()
    try:
        status = run(args.root, args.live, online=args.online_gpr)
    except Exception as exc:  # noqa: BLE001 - keep credentials and provider data out of scheduler logs
        print(json.dumps({'error': type(exc).__name__}))
        return 1
    print(json.dumps({'status': status}))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
