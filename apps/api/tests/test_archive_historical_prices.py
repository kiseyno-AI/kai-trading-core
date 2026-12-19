import gzip
import hashlib
import sqlite3
from datetime import date
from pathlib import Path

import pytest

from app.krx_archive.history import read_archive


def _inputs(root: Path):
    stocks = root / 'stocks'
    indices = root / 'indices'
    output = root / 'verified'
    stocks.mkdir()
    output.mkdir()
    stock = stocks / 'marcap-2010.csv.gz'
    with gzip.open(stock, 'wt') as f:
        f.write('Date,Market,MarketId,Code,Name,Open,High,Low,Close,Volume,Amount,Marcap,Stocks\n'
                '2010-01-04,KOSPI,STK,000001,A,11,15,10,13,10,130,13000,1000\n'
                '2010-01-04,KOSDAQ,KSQ,000002,B,0,0,0,15,1,15,1500,100\n'
                '2010-01-05,KOSDAQ,KSQ,000002,B,15,15,14,14,1,14,1400,100\n')
    files = {stock.name: stock}
    for folder in ('year_ks11', 'year_kq11'):
        index = indices / folder / '2010.csv'
        index.parent.mkdir(parents=True)
        index.write_text('Date,Open,High,Low,Close,Volume,Amount\n'
                         '2010-01-04,120.31,125.2,117,123.27,10,1200\n'
                         '2010-01-05,120.31,125.2,117,123.28,10,1200\n')
        files[f'{folder}/2010.csv'] = index
    manifest = root / 'SHA256.inputs'
    manifest.write_text(''.join(f'{hashlib.sha256(p.read_bytes()).hexdigest()} {name}\n'
                                for name, p in files.items()))
    return stocks, indices, manifest, output, date(2010, 1, 5)


def test_raw_panel_distinguishes_missing_market_day_from_unusable_prices(tmp_path):
    from app.krx_archive.historical_prices import archive
    args = _inputs(tmp_path)
    path, summary = archive(*args)
    assert summary['extension']['stock/KOSPI']['missing'] == ['2010-01-05']
    assert summary['extension']['stock/KOSDAQ']['missing'] == []
    assert summary['extension']['stock/KOSDAQ']['no_usable_prices'] == ['2010-01-04']
    assert summary['extension']['index/KOSDAQ']['usable_days'] == 2
    with read_archive(path) as db:
        assert db.execute('SELECT close, usable FROM prices WHERE symbol="000002" ORDER BY day').fetchall() == [
            (15, 0), (14, 1),
        ]
    assert archive(*args) == (path, summary)


def test_input_drift_does_not_replace_a_published_stage(tmp_path):
    from app.krx_archive.historical_prices import archive

    args = _inputs(tmp_path)
    path, _ = archive(*args)
    before = path.read_bytes()
    (args[1] / 'year_kq11/2010.csv').write_text('changed')
    with pytest.raises(ValueError, match='digest'):
        archive(*args)
    assert path.read_bytes() == before


def test_comparison_excludes_unusable_bars_and_preserves_differences(tmp_path):
    from app.krx_archive.historical_prices import archive, compare

    args = _inputs(tmp_path)
    path, _ = archive(*args)
    with sqlite3.connect(tmp_path / 'index_closes.sqlite3') as index:
        index.executescript("""
            CREATE TABLE index_closes(market,day,close);
            INSERT INTO index_closes VALUES('KOSPI','2010-01-04',123.27),
              ('KOSDAQ','2010-01-04',121),('KOSDAQ','2010-01-06',123.28);
        """)
    with sqlite3.connect(tmp_path / 'bars.sqlite3') as bars:
        bars.executescript("""
            CREATE TABLE bars(symbol,day,open,high,low,close,volume,usable);
            CREATE TABLE instruments(symbol,market);
            INSERT INTO instruments VALUES('000001','KOSPI'),('000002','KOSDAQ');
            INSERT INTO bars VALUES('000001','2010-01-04',11,15,10,12,10,1),
              ('000002','2010-01-04',1,1,1,1,1,1),
              ('000002','2010-01-05',15,15,14,14,2,1);
        """)
    report = compare(path, tmp_path, year=2010)
    assert report['stock']['comparable'] == 2
    assert report['stock']['same_ohlc'] == 1
    assert report['stock']['same_ohlcv'] == 0
    assert report['stock']['different_close'] == 1
    assert report['index']['KOSPI']['matched'] == 1
    assert report['index']['KOSDAQ']['missing'] == ['2010-01-06']
    assert report['index']['KOSDAQ']['different'] == [['2010-01-04', 121, 123.27]]


def test_optional_stock_extension_refuses_missing_years(tmp_path):
    from app.krx_archive.historical_prices import archive

    stocks, indices, manifest, output, _ = _inputs(tmp_path)
    with pytest.raises(ValueError, match='one source per year'):
        archive(stocks, indices, manifest, output, date(2015, 1, 2), stock_through_year=2015)
    assert not (output / 'historical_prices.sqlite3').exists()


def test_delisting_coverage_keeps_issuer_conflicts_and_post_event_rows_separate(tmp_path):
    from app.krx_archive.historical_prices import archive, kind_coverage

    path, _ = archive(*_inputs(tmp_path))
    events = tmp_path / 'actions.sqlite3'
    with sqlite3.connect(events) as db:
        db.executescript("""
            CREATE TABLE actions(event_id,symbol,event,effective_date,source);
            CREATE TABLE kind_details(event_id,issuer);
            INSERT INTO actions VALUES('A','000001','delisting','2010-01-05','KIND'),
              ('B','000002','delisting','2010-01-05','KIND'),
              ('C','000001','delisting','2010-01-05','KIND');
            INSERT INTO kind_details VALUES('A','A'),('B','B'),('C','old issuer');
        """)
    result = kind_coverage(path, events, date(2010, 1, 4), date(2010, 1, 5))
    assert result['events'] == 3
    assert result['name_and_code'] == 1
    assert result['code_only'] == 1
    assert result['unobserved'] == 1


def test_noncanonical_codes_are_not_inferred_from_historical_aliases(tmp_path):
    from app.krx_archive.historical_prices import archive

    args = _inputs(tmp_path)
    stock = args[0] / 'marcap-2010.csv.gz'
    old = hashlib.sha256(stock.read_bytes()).hexdigest()
    stock.write_bytes(gzip.compress(gzip.decompress(stock.read_bytes()).replace(b'000001', b'AB1234')))
    args[2].write_text(args[2].read_text().replace(old, hashlib.sha256(stock.read_bytes()).hexdigest()))
    with pytest.raises(ValueError, match='symbol'):
        archive(*args)
    assert not (args[3] / 'historical_prices.sqlite3').exists()
