"""Recover strictly earlier observations after cross-checking two sealed bar snapshots."""
from __future__ import annotations

import argparse
from collections import Counter
import json
import os
from pathlib import Path

from .history import build, read_archive


def _keys(db):
    return {
        (symbol, market, isin, kind): first
        for symbol, market, isin, kind, first in db.execute("""
            SELECT i.symbol, i.market, i.isin, i.kind,
                   (SELECT min(day) FROM bars b WHERE b.symbol=i.symbol) AS start_day
            FROM instruments i
            WHERE length(i.isin)=12 AND i.isin LIKE 'KR%' AND i.kind IS NOT NULL
              AND i.symbol IN (SELECT symbol FROM instruments GROUP BY symbol HAVING count(*)=1)
              AND i.isin IN (SELECT isin FROM instruments GROUP BY isin HAVING count(*)=1)
        """) if first
    }


def _overlap(db, symbol, first, last):
    return dict((day, (o, h, low, c)) for day, o, h, low, c in db.execute("""
        SELECT day,open,high,low,close FROM bars
        WHERE symbol=? AND day BETWEEN ? AND ? AND usable=1
    """, (symbol, first, last)))


def _project(output, sources):
    newer, older = sources
    current, previous = _keys(newer), _keys(older)
    counts = Counter(matched=len(current.keys() & previous.keys()), recovered=0, rows=0)
    output.execute("""CREATE TABLE prefix_bars(
        symbol TEXT, day TEXT, open INTEGER, high INTEGER, low INTEGER, close INTEGER,
        volume INTEGER, turnover INTEGER, source TEXT, captured_at TEXT, usable INTEGER,
        isin TEXT, matching_sessions INTEGER, PRIMARY KEY(symbol,day)) WITHOUT ROWID""")
    for key, first in current.items():
        if previous.get(key, first) >= first:
            continue
        symbol, _, isin, _ = key
        last, = older.execute('SELECT max(day) FROM bars WHERE symbol=?', (symbol,)).fetchone()
        left = _overlap(newer, symbol, first, last)
        right = _overlap(older, symbol, first, last)
        shared = left.keys() & right.keys()
        if len(shared) < 30:
            counts['too_short'] += 1
            continue
        if any(left[d] != right[d] for d in shared):
            counts['inconsistent'] += 1
            continue
        rows = older.execute("""
            SELECT symbol,day,open,high,low,close,volume,turnover,source,captured_at,usable,?,?
            FROM bars WHERE symbol=? AND day<? AND usable=1
        """, (isin, len(shared), symbol, first))
        n = output.executemany('INSERT INTO prefix_bars VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)', rows).rowcount
        counts['recovered'] += int(n > 0)
        counts['rows'] += n
    return dict(counts)


def recover(archive, earlier):
    with read_archive(archive / 'bars.sqlite3') as current, read_archive(earlier / 'bars.sqlite3') as previous:
        inputs = (current, previous)
        snapshots = [db.execute('SELECT snapshot FROM archive_metadata').fetchone()[0] for db in inputs]
        if snapshots[0] == snapshots[1]:
            raise ValueError('expected distinct archives')
        return build(archive, 'prefix', _project, inputs, json.dumps(snapshots))


if __name__ == '__main__':
    os.nice(15)
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--archive', type=Path, required=True)
    parser.add_argument('--earlier', type=Path, required=True)
    args = parser.parse_args()
    with read_archive(recover(args.archive, args.earlier)) as db:
        print(db.execute('SELECT counts FROM archive_metadata').fetchone()[0])
