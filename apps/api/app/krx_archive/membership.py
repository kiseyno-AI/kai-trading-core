"""Project dated KOSPI and KOSDAQ membership without consulting today's symbol master."""

import json
import sqlite3
from collections.abc import Callable, Iterable
from datetime import date
from hashlib import sha256

from app.market.symbol_codes import KRX_SHORT_CODE_PATTERN

from .times import source_time


_MARKETS = ('KOSDAQ', 'KOSPI')
_SOURCE = 'pykrx_market_ohlcv'


def _check_count(count, expected):
    if type(count) is not int or count != expected:
        raise ValueError('inconsistent membership count')


def _both_markets(value):
    return isinstance(value, list) and sorted(value) == list(_MARKETS)


def _snapshot(row):
    day = date.fromisoformat(row['trade_date'])
    captured = source_time(row['completed_at'])
    run_id = int(row['id'])
    if (
        row['market'] != 'KRX' or row['source'] != 'pykrx'
        or row['status'] not in ('completed', 'completed_with_errors')
        or captured.date() < day or captured < source_time(row['started_at'])
        or not 0 < run_id < 2**63
    ):
        raise ValueError('invalid membership observation')

    metadata = json.loads(row['run_metadata'])
    universe = metadata['universe_snapshot']
    manifest = universe['market_membership']
    markets = manifest['markets']
    requested = metadata['requested_symbols']
    total = int(row['symbols_total'])
    if (
        metadata['limited_run'] is not False or metadata.get('symbol') not in (None, '')
        or not _both_markets(metadata['markets']) or not _both_markets(universe['markets'])
        or universe['source'] != 'pykrx' or universe['universe_source'] != _SOURCE
        or universe['market_status'] != dict.fromkeys(_MARKETS, _SOURCE)
        or universe['complete'] is not True or universe['unavailable_markets'] != []
        or universe.get('market_errors', []) != [] or universe['latest_trade_date'] != day.isoformat()
        or universe['membership_basis'] != 'end_date_snapshot'
        or manifest['schema_version'] != 'pykrx_market_membership_v1'
        or manifest['membership_basis'] != 'end_date_snapshot'
        or not isinstance(markets, dict) or set(markets) != set(_MARKETS)
        or not isinstance(requested, list) or len(requested) != total
    ):
        raise ValueError('incomplete membership evidence')
    _check_count(universe['symbol_count'], total)
    _check_count(manifest['symbol_count'], total)
    historical = universe.get('point_in_time') is True and universe.get('current_universe_mutated') is False
    _check_count(universe['persisted_count'], 0 if historical else total)

    members = set()
    for entry in markets.values():
        symbols = entry['symbols']
        if not isinstance(symbols, list) or not symbols or not all(map(KRX_SHORT_CODE_PATTERN.fullmatch, symbols)):
            raise ValueError('invalid market symbols')
        _check_count(entry['symbol_count'], len(symbols))
        digest = sha256('\n'.join(sorted(symbols)).encode()).hexdigest()
        if digest != entry['membership_sha256'] or len(set(symbols)) != len(symbols) or members.intersection(symbols):
            raise ValueError('invalid market membership')
        members.update(symbols)
    if len(members) != total or members != set(requested):
        raise ValueError('inconsistent admission scope')
    return day.isoformat(), captured, run_id, markets


def import_membership(
    db: sqlite3.Connection, rows: Callable[[str], Iterable[dict[str, str | None]]],
) -> dict[str, int]:
    """Store only the source session and its observed members, never a validity range."""
    db.execute("""CREATE TABLE market_membership(
        day TEXT NOT NULL, market TEXT NOT NULL, symbol TEXT NOT NULL, available_at TEXT NOT NULL,
        eod_run_id INTEGER NOT NULL, membership_sha256 TEXT NOT NULL,
        PRIMARY KEY(day,symbol)) WITHOUT ROWID""")
    proofs = {}
    conflicts = set()
    skipped = 0
    for row in rows('eod_collection_runs'):
        try:
            day, captured, run_id, markets = _snapshot(row)
        except (KeyError, TypeError, ValueError, OverflowError):
            skipped += 1
            continue
        if day in conflicts:
            continue
        digests = tuple(markets[m]['membership_sha256'] for m in _MARKETS)
        if day in proofs:
            previous, observed = proofs[day]
            if previous != digests:
                # Neither a later repeat nor the order of the dump resolves a disagreement.
                conflicts.add(day)
                del proofs[day]
                db.execute('DELETE FROM market_membership WHERE day=?', (day,))
            elif (captured, run_id) < observed:
                db.execute('UPDATE market_membership SET available_at=?,eod_run_id=? WHERE day=?',
                           (captured.isoformat(), run_id, day))
                proofs[day] = (digests, (captured, run_id))
            continue
        proofs[day] = (digests, (captured, run_id))
        available = captured.isoformat()
        for market, entry in markets.items():
            db.executemany('INSERT INTO market_membership VALUES(?,?,?,?,?,?)', (
                (day, market, symbol, available, run_id, entry['membership_sha256'])
                for symbol in entry['symbols']
            ))
    count = db.execute('SELECT count(*) FROM market_membership').fetchone()[0]
    return dict(market_membership=count, days=len(proofs), skipped=skipped, conflicting_days=len(conflicts))
