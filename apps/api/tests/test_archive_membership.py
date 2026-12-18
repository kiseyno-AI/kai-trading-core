import json
import sqlite3
from hashlib import sha256

import pytest

from app.krx_archive.membership import import_membership


@pytest.fixture
def archive():
    db = sqlite3.connect(':memory:')
    yield db
    db.close()


def sample(kospi='000660', kosdaq='0305A0', **changes):
    markets = {'KOSPI': kospi, 'KOSDAQ': kosdaq}
    manifest = {
        'schema_version': 'pykrx_market_membership_v1', 'membership_basis': 'end_date_snapshot',
        'symbol_count': 2, 'markets': {
            market: {'symbols': [symbol], 'symbol_count': 1,
                     'membership_sha256': sha256(symbol.encode()).hexdigest()}
            for market, symbol in markets.items()
        },
    }
    snapshot = {
        'source': 'pykrx', 'universe_source': 'pykrx_market_ohlcv', 'markets': list(markets),
        'latest_trade_date': '2026-10-21', 'complete': True, 'symbol_count': 2, 'persisted_count': 0,
        'point_in_time': True, 'current_universe_mutated': False, 'membership_basis': 'end_date_snapshot',
        'market_status': dict.fromkeys(markets, 'pykrx_market_ohlcv'), 'unavailable_markets': [],
        'market_errors': [], 'market_membership': manifest,
    }
    metadata = {
        'limited_run': False, 'symbol': None, 'requested_symbols': list(markets.values()),
        'markets': list(markets), 'universe_snapshot': snapshot, 'other': 'private-payload',
    }
    return {
        'market': 'KRX', 'source': 'pykrx', 'status': 'completed', 'id': '5',
        'trade_date': '2026-10-21', 'symbols_total': '2', 'run_metadata': json.dumps(metadata),
        'started_at': '2026-10-22 00:00:00+00', 'completed_at': '2026-10-22 01:00:00+00',
        **changes,
    }


def test_later_recovery_keeps_original_session_and_completion_time(archive):
    rows = {'eod_collection_runs': [sample()]}
    counts = import_membership(archive, rows.__getitem__)
    assert counts == {'market_membership': 2, 'days': 1, 'skipped': 0, 'conflicting_days': 0}
    assert archive.execute(
        'SELECT day,market,symbol,available_at,eod_run_id FROM market_membership ORDER BY market'
    ).fetchall() == [
        ('2026-10-21', 'KOSDAQ', '0305A0', '2026-10-22T10:00:00+09:00', 5),
        ('2026-10-21', 'KOSPI', '000660', '2026-10-22T10:00:00+09:00', 5),
    ]
    assert 'private-payload' not in '\n'.join(archive.iterdump())
    assert archive.in_transaction


def changed(path, value):
    row = sample()
    data = json.loads(row['run_metadata'])
    target = data
    *parents, key = path.split('.')
    for part in parents:
        target = target[part]
    target[key] = value
    row['run_metadata'] = json.dumps(data)
    return row


def test_incomplete_or_inconsistent_runs_publish_neither_market(archive):
    manifest = 'universe_snapshot.market_membership.'
    rows = [
        sample(run_metadata=None), sample(run_metadata='{'), sample(run_metadata='[]'),
        sample(source='kis'), sample(status='running'), sample(symbols_total='1'),
        sample(trade_date='2026-10-20'), sample(completed_at=None),
        sample(completed_at='2026-10-22'), sample(completed_at='2026-10-19 01:00:00+00'),
        sample(kospi='00066'), sample(kospi='0305A0'),
        changed('limited_run', True), changed('symbol', '000660'), changed('markets', ['KOSPI']),
        changed('requested_symbols', ['000660', '005930']),
        changed('markets', {'KOSPI': 1, 'KOSDAQ': 1}),
        changed('universe_snapshot.complete', False), changed('universe_snapshot.persisted_count', 1),
        changed('universe_snapshot.unavailable_markets', ['KOSPI']),
        changed('universe_snapshot.universe_source', 'kis_master_fallback'),
        changed('universe_snapshot.market_status.KOSPI', 'kis_master_fallback'),
        changed(manifest + 'markets', ['KOSPI', 'KOSDAQ']),
        changed(manifest + 'schema_version', 'unknown'), changed(manifest + 'symbol_count', 1),
        changed(manifest + 'markets.KOSPI.symbol_count', True),
        changed(manifest + 'markets.KOSPI.membership_sha256', 'bad'),
        changed(manifest + 'markets.KOSDAQ.symbols', []),
    ]
    assert import_membership(archive, lambda _: rows)['skipped'] == len(rows)
    assert archive.execute('SELECT count(*) FROM market_membership').fetchone() == (0,)


def test_duplicate_runs_keep_earliest_proven_completion(archive):
    first = sample(id='3')
    data = json.loads(first['run_metadata'])
    data['universe_snapshot'].update(point_in_time=False, current_universe_mutated=True, persisted_count=2)
    first['run_metadata'] = json.dumps(data)
    rows = [sample(completed_at='2026-10-22 01:01:00+00'), first, sample()]
    counts = import_membership(archive, lambda _: rows)
    assert counts['days'] == 1 and counts['market_membership'] == 2
    assert archive.execute('SELECT DISTINCT eod_run_id FROM market_membership').fetchall() == [(3,)]


def test_different_valid_market_assignments_quarantine_whole_day_even_on_later_repeat(archive):
    rows = [sample(), sample('0305A0', '000660', id='7'), sample(id='8')]
    counts = import_membership(archive, lambda _: rows)
    assert counts['days'] == counts['market_membership'] == 0
    assert counts['conflicting_days'] == 1
    assert archive.execute('SELECT count(*) FROM market_membership').fetchone() == (0,)
