"""Build a local, prospective OHLCV reference from cached official frames and a sealed peer."""

import argparse
import csv
import io
import json
import sqlite3
from collections import defaultdict
from contextlib import closing
from datetime import date
from hashlib import file_digest, sha256
from pathlib import Path

from app.krx_archive import access
from app.krx_archive.openapi import _publish
from app.krx_archive.preopen_auction import _private
from app.krx_archive.sessions import xkrx
from app.krx_archive.times import source_time
from app.market.symbol_codes import KRX_SHORT_CODE_PATTERN


def _verify(path, expected):
    if path.resolve() != path or not path.is_file() or any(
        Path(str(path) + suffix).exists() for suffix in ('-wal', '-journal')
    ):
        raise ValueError('expected a sealed peer')
    with path.open('rb') as stream:
        if file_digest(stream, 'sha256').hexdigest() != expected:
            raise ValueError('wrong peer digest')


def _matches(db, day, market, code, prices):
    return db.execute(
        "SELECT open,high,low,close,volume FROM prices WHERE day=? AND series='stock' "
        "AND market=? AND symbol=? AND usable=1", (day, market, code),
    ).fetchall() == [prices]


def _prefixes(db, path, checksum, groups):
    if path is None and checksum is None:
        return {}
    if not path or not checksum:
        raise ValueError('missing prefix pin')
    _verify(path, checksum)
    earlier = {}
    with closing(sqlite3.connect(path.as_uri() + '?mode=ro&immutable=1', uri=True)) as source:
        for day, code, op, high, low, close, volume, isin, captured in source.execute(
            "SELECT day,symbol,open,high,low,close,volume,isin,captured_at FROM prefix_bars "
            "WHERE usable=1 AND source='pykrx' AND matching_sessions>=30"
        ):
            markets = [m for m in ('KOSPI', 'KOSDAQ') if code in groups.get((day, m), ())]
            if not markets:
                continue
            prices = (op, high, low, close, volume)
            if (len(markets) != 1 or not isin or len(isin) != 12 or not isin.startswith('KR')
                    or not xkrx().session_close(day).to_pydatetime() <= source_time(captured) <= access.now()
                    or not _matches(db, day, markets[0], code, prices)):
                raise ValueError('unverified prefix')
            item = earlier.setdefault(code, {'market': markets[0], 'isin': isin, 'bars': {}})
            if item['isin'] != isin or item['market'] != markets[0] or day in item['bars']:
                raise ValueError('ambiguous prefix')
            item['bars'][day] = prices
    _verify(path, checksum)
    return earlier


def prepare(scope: Path, official: Path, peer: Path, checksum: str, output: Path,
            *, prefix: Path | None = None, prefix_checksum: str | None = None) -> int:
    """Read only requested symbols. No provider, production database, or agent calls."""
    _private(output)
    _verify(peer, checksum)
    groups = defaultdict(set)
    raw_scope = scope.read_bytes()
    for day, market, symbol in csv.reader(io.StringIO(raw_scope.decode())):
        if (date.fromisoformat(day).isoformat() != day or market not in ('KOSPI', 'KOSDAQ')
                or not KRX_SHORT_CODE_PATTERN.fullmatch(symbol) or symbol in groups[day, market]):
            raise ValueError('invalid scope')
        groups[day, market].add(symbol)

    inputs = sha256(raw_scope + checksum.encode())
    bars: dict[str, dict] = {}
    count = 0
    with closing(sqlite3.connect(peer.as_uri() + '?mode=ro&immutable=1', uri=True)) as db:
        earlier = _prefixes(db, prefix, prefix_checksum, groups)
        inputs.update((prefix_checksum or '').encode())
        count += sum(len(x['bars']) for x in earlier.values())
        for (day, market), codes in sorted(groups.items()):
            codes = {c for c in codes if c not in earlier or day not in earlier[c]['bars']}
            if not codes:
                continue
            if xkrx().session_close(day).to_pydatetime() > access.now():
                raise ValueError('incomplete session')
            frame = official / f"{day.replace('-', '')}_{market}.csv"
            if frame.is_symlink():
                raise ValueError('unexpected archive link')
            raw = frame.read_bytes()
            inputs.update(frame.name.encode() + sha256(raw).digest())
            rows = csv.reader(io.StringIO(raw.decode()))
            if next(rows) != ['code', '시가', '고가', '저가', '종가', '거래량', '거래대금']:
                raise ValueError('unexpected frame')
            seen = set()
            for code, op, high, low, close, volume, _ in rows:
                if code not in codes:
                    continue
                if code in seen or day in bars.get(code, {}):
                    raise ValueError('duplicate reference')
                seen.add(code)
                prices = tuple(map(int, (op, high, low, close, volume)))
                if min(prices) <= 0 or not prices[2] <= min(prices[0], prices[3]) <= max(prices[0], prices[3]) <= prices[1]:
                    continue
                if _matches(db, day, market, code, prices):
                    bars.setdefault(code, {})[day] = [market, *prices]
                    count += 1
    _verify(peer, checksum)
    raw = json.dumps({'version': 1, 'verified_at': access.now().isoformat(),
                      'sources': inputs.hexdigest(), 'prefix': earlier, 'bars': bars}, sort_keys=True, separators=(',', ':')).encode()
    if not count or len(raw) > 8 << 20:
        raise ValueError('empty or oversized history')
    _publish(output / 'verified-history.json', raw)
    _publish(output / 'verified-history.sha256', sha256(raw).hexdigest().encode())
    return count


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ('scope', 'official', 'peer', 'output'):
        parser.add_argument('--' + name, required=True, type=Path)
    parser.add_argument('--checksum', required=True)
    parser.add_argument('--prefix', type=Path)
    parser.add_argument('--prefix-checksum')
    print(prepare(**vars(parser.parse_args())))
