from datetime import date, timedelta
import sqlite3

from app.krx_archive.history import build, import_bars
from app.krx_archive.gaps import recover


def test_prefix_only_with_same_isin_and_consistent_prices(tmp_path):
    earlier = tmp_path / 'old'
    earlier.mkdir()
    for old, target in [(False, tmp_path), (True, earlier)]:
        src = dict(symbols=[], daily_price_bars=[])
        for i in range(1, 6):
            identifier = i + 10 * old
            src['symbols'].append(dict(id=identifier, symbol=f'{i:06}', market='KOSPI', instrument_type='equity',
                                       standard_code=None if i == 3 else f'KR{i:010}' if i != 2 or old else 'KR0999999999'))
            for j in range(0 if old else 2, 50):
                if i == 5 and j > 16:
                    break
                src['daily_price_bars'].append(dict(
                    symbol_id=identifier, trade_date=(date(2023, 1, 1) + timedelta(days=j)).isoformat(),
                    open_price=100 if j else 0, high_price=115, low_price=99,
                    close_price=111 if old and i == 4 and j == 41 else 110, volume=100, turnover=None,
                    source='archive', captured_at='2025-02-01'))
        build(target, 'bars', import_bars, src.__getitem__, target.name)
    result = recover(tmp_path, earlier)
    with sqlite3.connect(result) as db:
        assert db.execute('SELECT symbol,day FROM prefix_bars').fetchall() == [('000001', '2023-01-02')]
    assert recover(tmp_path, earlier) == result
    with sqlite3.connect(tmp_path / 'bars.sqlite3') as db:
        assert db.execute('SELECT min(day) FROM bars').fetchone() == ('2023-01-03',)
