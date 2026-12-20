import sqlite3
import pytest
from app.krx_archive.history import build, parse_copy, import_bars


def test_research_dump_never_executes_sql_and_preserves_missing_values(tmp_path):
    fields = ['COPY public.symbols (id, symbol, name_ko, market) FROM stdin;\n',
              '7\t005930\tA\\\\B\tKOSPI\n', '\\.\n', 'DROP TABLE instruments;\n']
    stocks = list(parse_copy('symbols', fields))
    assert stocks[0]['name_ko'] == 'A\\B'
    bars = [dict(symbol_id='7',trade_date=day,open_price='100',high_price='109',low_price='95',
                 close_price='101',volume='8',turnover='0',source='archived',captured_at='2026-10-10')
            for day in ['2025-08-01', '2025-08-04']]
    bars[1]['open_price'] = '0'
    src = dict(symbols=stocks, daily_price_bars=bars)
    path = build(tmp_path, 'bars', import_bars, src.__getitem__, 'snapshot')
    with sqlite3.connect(path) as db:
        assert db.execute('select symbol,usable,turnover from bars order by day').fetchall() == [
            ('005930',1,None),('005930',0,None)]
    assert build(tmp_path,'bars',import_bars,lambda _: pytest.fail(), 'snapshot') == path
    with pytest.raises(ValueError):
        build(tmp_path,'bars',import_bars,src.__getitem__, 'different')
    with pytest.raises(ValueError):
        list(parse_copy('symbols', fields[:2]))


def test_failed_stage_is_not_published(tmp_path):
    def invalid(db, rows):
        db.execute('create table bad (a int)')
        raise ValueError
    with pytest.raises(ValueError):
        build(tmp_path, 'bars', invalid, None, 'sample')
    assert not list(tmp_path.glob('*.sqlite3'))

def test_cli_rejects_live_data_sources_and_changed_snapshot(tmp_path):
    from app.krx_archive.history import main
    output = tmp_path / 'output'
    output.mkdir()
    for stage in ['bars', 'risk', 'flow', 'filings']:
        with pytest.raises(SystemExit):
            main([stage, '--archive', str(output), '--input-dir', str(tmp_path)])
    path = tmp_path / 'industry.csv'
    path.write_text('industry,series,observation_date,value,unit,known_at,source\n'
                    'energy,oil,2025-02-28,50,USD,2026-10-02T03:01:00Z,prices\n')
    args = ['supplements', '--archive', str(output), '--input-dir', str(tmp_path)]
    main(args)
    path.write_text(path.read_text().replace(',50,', ',51,'))
    with pytest.raises(ValueError, match='changed'):
        main(args)
    with sqlite3.connect(output / 'supplements.sqlite3') as db:
        assert db.execute('select value from industry').fetchone() == ('50',)


def test_offline_index_snapshot_ignores_stock_files(tmp_path):
    from app.krx_archive.history import _input_hash
    source = tmp_path / '2026-12-14'
    source.mkdir()
    index = source / 'KOSPI-index.json'
    index.write_text('1')
    digest = _input_hash(tmp_path, 'index_closes')
    (source / '005930-stock.json').write_text('2')
    assert digest == _input_hash(tmp_path, 'index_closes')
    index.write_text('3')
    assert digest != _input_hash(tmp_path, 'index_closes')


def test_unchanged_backup_fingerprint_does_not_vouch_for_old_statement_identity(tmp_path):
    from contextlib import closing
    from app.krx_archive.history import main

    source = tmp_path / 'backup.dump'
    source.write_bytes(b'PGDMP')
    fingerprint = f'{source.name}/{source.stat().st_size}/{source.stat().st_mtime_ns}'
    with closing(sqlite3.connect(tmp_path / 'filings.sqlite3')) as db:
        db.execute('CREATE TABLE archive_metadata(snapshot TEXT)')
        db.execute('INSERT INTO archive_metadata VALUES(?)', (fingerprint,))
        db.commit()
    with pytest.raises(ValueError, match='rebuild'):
        main(['filings', '--archive', str(tmp_path), '--dump', str(source)])
