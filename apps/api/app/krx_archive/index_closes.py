"""Project existing preopen KIS index captures without loading broker clients."""

from datetime import UTC, date, datetime
from decimal import Decimal, InvalidOperation
from hashlib import sha256
import json
from pathlib import Path
import sqlite3

from .sessions import xkrx
from .times import source_time


def _series(path: Path, market: str):
    if not path.is_file():
        raise ValueError('expected a regular index file')
    with path.open('rb') as stream:
        raw = stream.read(65537)
    if len(raw) > 65536:
        raise ValueError('oversized index file')
    data = json.loads(raw)
    if not isinstance(data, dict):
        raise ValueError('invalid index file')
    digest = data.pop('series_sha256', None)
    if sha256(json.dumps(data, sort_keys=True, separators=(',', ':')).encode()).hexdigest() != digest:
        raise ValueError('invalid index checksum')

    source = path.parent.name
    if date.fromisoformat(source).isoformat() != source:
        raise ValueError('invalid source date')
    cal = xkrx()
    target = cal.next_session(source).date().isoformat()
    days = [s.date().isoformat() for s in cal.sessions_window(source, -21)]
    expected = dict(schema_version='krx_stock_strength_history_v1', source='kis_original_daily_history',
                    kind='index', price_basis='index_points', market=market, symbol=None,
                    source_market_date=source, market_date=target, dates=days)
    closes = data.pop('closes', None)
    stamp = data.pop('collected_at', None)
    if data != expected or not isinstance(stamp, str) or not isinstance(closes, list) or len(closes) != 21:
        raise ValueError('invalid index binding')
    captured = source_time(stamp)
    if not cal.session_close(source) <= captured < cal.session_open(target) or captured > datetime.now(UTC):
        raise ValueError('invalid index capture time')
    for day, close in zip(days, closes, strict=True):
        if not isinstance(close, str):
            raise ValueError('invalid index close')
        try:
            points = Decimal(close)
        except InvalidOperation as exc:
            raise ValueError('invalid index close') from exc
        # Match the canonical writer and avoid silently rounding a NUMERIC projection.
        if (not points.is_finite() or points <= 0 or str(points) != close
                or Decimal(format(float(points), '.15g')) != points):
            raise ValueError('invalid index close')
        yield day, close, captured.isoformat(), digest


def import_index_closes(db: sqlite3.Connection, root: Path) -> dict[str, int]:
    """Keep the first observed copy of each close in the caller's archive transaction."""
    if root.is_symlink() or not root.is_dir():
        raise ValueError('expected a local index directory')
    rows = {}
    for folder in sorted(root.iterdir()):
        if folder.is_symlink():
            raise ValueError('symlinked source directory')
        for market in ('KOSPI', 'KOSDAQ'):
            path = folder / f'{market}-index.json'
            if path.is_symlink():
                raise ValueError('symlinked index file')
            if not path.exists():
                continue
            for day, close, captured, digest in _series(path, market):
                # Verified preopen windows are disjoint and source folders are chronological.
                first = rows.setdefault((market, day), (close, captured, folder.name, digest))
                if Decimal(first[0]) != Decimal(close):
                    raise ValueError('conflicting index closes')
    if not rows:
        raise ValueError('no index captures')
    db.execute("""CREATE TABLE index_closes (
        market TEXT, day TEXT, close NUMERIC, available_at TEXT,
        source_market_date TEXT, series_sha256 TEXT, PRIMARY KEY(market,day)) WITHOUT ROWID""")
    db.executemany('INSERT INTO index_closes VALUES (?,?,?,?,?,?)',
                   ((*key, *values) for key, values in rows.items()))
    return {'index_closes': len(rows)}
