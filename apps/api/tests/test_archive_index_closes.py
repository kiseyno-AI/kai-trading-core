import hashlib
import json
import sqlite3

import pytest

from app.krx_archive.index_closes import import_index_closes


DAYS = [f'2025-04-{n:02}' for n in (2, 3, 4, 7, 8, 9, 10, 11, 14, 15, 16, 17, 18, 21, 22, 23, 24, 25, 28, 29, 30)]


def snapshot(root, market='KOSPI', days=DAYS, **changes):
    folder = root / days[-1]
    folder.mkdir(exist_ok=True)
    data = dict(schema_version='krx_stock_strength_history_v1', source='kis_original_daily_history',
                market=market, symbol=None, kind='index', price_basis='index_points',
                source_market_date=days[-1], market_date='2025-05-02', dates=days,
                closes=['2151.70'] * 21, collected_at='2025-04-30T21:00:00+00:00')
    data.update(changes)
    raw = json.dumps(data, sort_keys=True, separators=(',', ':')).encode()
    data['series_sha256'] = hashlib.sha256(raw).hexdigest()
    path = folder / f'{market}-index.json'
    path.write_text(json.dumps(data))
    return path


def test_only_index_files_preserve_the_first_verified_capture(tmp_path):
    first = snapshot(tmp_path)
    (first.parent / 'KOSPI-000001.json').write_text('unrelated')
    snapshot(tmp_path, market='KOSDAQ')
    snapshot(tmp_path, days=DAYS[1:] + ['2025-05-02'], market_date='2025-05-07',
             collected_at='2025-05-02T07:00:00Z')
    db = sqlite3.connect(':memory:')
    assert import_index_closes(db, tmp_path)['index_closes'] == 43
    assert db.execute("SELECT close,available_at FROM index_closes WHERE market='KOSPI' "
                      "AND day='2025-04-30'").fetchone() == (2151.70, '2025-05-01T06:00:00+09:00')


@pytest.mark.parametrize('changes', [
    {'kind': 'stock'}, {'symbol': '000001'}, {'price_basis': 'original'},
    {'source_market_date': '2025-04-29'}, {'market_date': '2025-05-01'},
    {'collected_at': '2025-04-30T06:29:59Z'}, {'collected_at': '2025-05-02T00:00:00Z'},
    {'collected_at': '2025-04-30T22:00:00'}, {'closes': ['2151.70'] * 20},
    {'closes': ['NaN'] * 21}, {'closes': ['0'] * 21}, {'closes': ['001.00'] * 21},
    {'closes': ['2151.123456789012'] * 21}, {'closes': [True] * 21},
])
def test_rejects_invalid_capture_even_with_matching_hash(tmp_path, changes):
    snapshot(tmp_path, **changes)
    with pytest.raises(ValueError):
        import_index_closes(sqlite3.connect(':memory:'), tmp_path)


def test_rejects_wrong_sessions(tmp_path):
    snapshot(tmp_path, days=['2025-04-01', *DAYS[1:]])
    with pytest.raises(ValueError):
        import_index_closes(sqlite3.connect(':memory:'), tmp_path)


def test_rejects_modified_close(tmp_path):
    path = snapshot(tmp_path)
    path.write_text(path.read_text().replace('2151.70', '2151.71'))
    with pytest.raises(ValueError):
        import_index_closes(sqlite3.connect(':memory:'), tmp_path)


def test_rejects_conflicting_overlaps(tmp_path):
    snapshot(tmp_path)
    snapshot(tmp_path, days=DAYS[1:] + ['2025-05-02'], market_date='2025-05-07',
             collected_at='2025-05-02T07:00:00Z', closes=['2151.71'] * 21)
    with pytest.raises(ValueError, match='conflict'):
        import_index_closes(sqlite3.connect(':memory:'), tmp_path)


def test_rejects_symlinked_snapshot(tmp_path):
    path = snapshot(tmp_path)
    path.symlink_to(path.rename(path.with_suffix('.bak')))
    with pytest.raises(ValueError):
        import_index_closes(sqlite3.connect(':memory:'), tmp_path)
